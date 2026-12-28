"""Pure, stdlib-only pipeline for the FDA Recall Signal actor.

Everything in this module is deterministic and network-free so it can be unit
tested offline: input validation, openFDA search construction, record
normalization, deduplication and the paginated collect loop. Fetching,
pushing and charging are injected callables.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Awaitable, Callable
from urllib.parse import quote

CATEGORIES: tuple[str, ...] = ("food", "drug", "device")
CLASSIFICATIONS: tuple[str, ...] = ("Class I", "Class II", "Class III")
DEFAULT_DAYS_BACK = 30
DEFAULT_MAX_ITEMS = 100
MAX_ITEMS_LIMIT = 1000
MAX_PAGE_SIZE = 100
MAX_SKIP = 10000
RESULT_EVENT = "result-found"
ACTOR_START_EVENT = "apify-actor-start"

OPENFDA_ENDPOINTS: dict[str, str] = {
    "food": "https://api.fda.gov/food/enforcement.json",
    "drug": "https://api.fda.gov/drug/enforcement.json",
    "device": "https://api.fda.gov/device/enforcement.json",
}

# Output fields every normalized record carries (None when the source omits it).
NORMALIZED_FIELDS: tuple[str, ...] = (
    "recall_number",
    "source_center",
    "source_endpoint",
    "status",
    "classification",
    "product_description",
    "reason_for_recall",
    "recalling_firm",
    "city",
    "state",
    "country",
    "distribution_pattern",
    "recall_initiation_date",
    "report_date",
    "center_classification_date",
    "event_id",
    "product_type",
    "source_url",
)

_CLASSIFICATION_MAP: dict[str, str] = {
    "class i": "Class I",
    "class 1": "Class I",
    "i": "Class I",
    "1": "Class I",
    "class ii": "Class II",
    "class 2": "Class II",
    "ii": "Class II",
    "2": "Class II",
    "class iii": "Class III",
    "class 3": "Class III",
    "iii": "Class III",
    "3": "Class III",
}
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_STATE_RE = re.compile(r"[A-Za-z]{2}")
_COMPACT_DATE_RE = re.compile(r"\d{8}")


class InputValidationError(ValueError):
    """Actor input is invalid (the caller should fix the input, not retry)."""


@dataclass(frozen=True)
class RunConfig:
    categories: tuple[str, ...]
    date_from: date
    date_to: date
    classification: str | None = None
    state: str | None = None
    firm: str | None = None
    max_items: int = DEFAULT_MAX_ITEMS
    openfda_api_key: str | None = None
    page_size: int = MAX_PAGE_SIZE


def _has_value(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str) and not value.strip():
        return False
    return True


def parse_date(value: Any, field: str) -> date:
    """Parse a strict YYYY-MM-DD string."""
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value.strip()):
        raise InputValidationError(f"{field} must be YYYY-MM-DD, got {value!r}")
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError as exc:
        raise InputValidationError(f"{field} is not a valid calendar date: {value!r}") from exc


def validate_input(raw: Any, today: date | None = None) -> RunConfig:
    """Validate and normalize raw actor input into an immutable RunConfig."""
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise InputValidationError("actor input must be a JSON object")
    today = today or datetime.now(timezone.utc).date()

    raw_category = raw.get("category")
    if not _has_value(raw_category):
        raw_category = "all"
    if not isinstance(raw_category, str):
        raise InputValidationError("category must be one of: food, drug, device, all")
    category = raw_category.strip().lower()
    if category == "all":
        categories: tuple[str, ...] = CATEGORIES
    elif category in CATEGORIES:
        categories = (category,)
    else:
        raise InputValidationError(
            f"category must be one of: food, drug, device, all (got {raw_category!r})"
        )

    raw_to, raw_from = raw.get("date_to"), raw.get("date_from")
    date_to = parse_date(raw_to, "date_to") if _has_value(raw_to) else today
    date_from = (
        parse_date(raw_from, "date_from")
        if _has_value(raw_from)
        else date_to - timedelta(days=DEFAULT_DAYS_BACK)
    )
    if date_from > date_to:
        raise InputValidationError(
            f"date_from ({date_from.isoformat()}) must be on or before date_to ({date_to.isoformat()})"
        )

    classification = None
    raw_classification = raw.get("classification")
    if _has_value(raw_classification):
        if not isinstance(raw_classification, str):
            raise InputValidationError("classification must be Class I, Class II or Class III")
        classification = _CLASSIFICATION_MAP.get(raw_classification.strip().lower())
        if classification is None:
            raise InputValidationError(
                f"classification must be Class I, Class II or Class III (got {raw_classification!r})"
            )

    state = None
    raw_state = raw.get("state")
    if _has_value(raw_state):
        if not isinstance(raw_state, str) or not _STATE_RE.fullmatch(raw_state.strip()):
            raise InputValidationError(f"state must be a two-letter US state code (got {raw_state!r})")
        state = raw_state.strip().upper()

    firm = None
    raw_firm = raw.get("firm")
    if _has_value(raw_firm):
        if not isinstance(raw_firm, str):
            raise InputValidationError("firm must be text")
        firm = " ".join(raw_firm.split())
        if len(firm) > 200:
            raise InputValidationError("firm must be at most 200 characters")
        if not firm:
            firm = None

    raw_max = raw.get("max_items")
    if not _has_value(raw_max):
        max_items = DEFAULT_MAX_ITEMS
    else:
        if isinstance(raw_max, bool):
            raise InputValidationError("max_items must be an integer between 1 and 1000")
        if isinstance(raw_max, int):
            max_items = raw_max
        elif isinstance(raw_max, float) and raw_max.is_integer():
            max_items = int(raw_max)
        elif isinstance(raw_max, str) and re.fullmatch(r"[+-]?\d+", raw_max.strip()):
            max_items = int(raw_max.strip())
        else:
            raise InputValidationError("max_items must be an integer between 1 and 1000")
        if not 1 <= max_items <= MAX_ITEMS_LIMIT:
            raise InputValidationError(
                f"max_items must be between 1 and {MAX_ITEMS_LIMIT} (got {max_items})"
            )

    api_key = None
    raw_key = raw.get("openfda_api_key")
    if _has_value(raw_key):
        if not isinstance(raw_key, str):
            raise InputValidationError("openfda_api_key must be text")
        api_key = raw_key.strip() or None

    return RunConfig(
        categories=categories,
        date_from=date_from,
        date_to=date_to,
        classification=classification,
        state=state,
        firm=firm,
        max_items=max_items,
        openfda_api_key=api_key,
        page_size=min(max_items, MAX_PAGE_SIZE),
    )


def _escape_phrase(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def build_search(cfg: RunConfig) -> str:
    """Build the openFDA Lucene-style search expression for a RunConfig."""
    clauses = [
        f"report_date:[{cfg.date_from.strftime('%Y%m%d')}+TO+{cfg.date_to.strftime('%Y%m%d')}]"
    ]
    if cfg.classification:
        clauses.append(f'classification:"{cfg.classification}"')
    if cfg.state:
        clauses.append(f'state:"{cfg.state}"')
    if cfg.firm:
        clauses.append(f'recalling_firm:"{_escape_phrase(cfg.firm)}"')
    return " AND ".join(clauses)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    return str(value)


def _iso_date(value: Any) -> str | None:
    text = _text(value)
    if text is None:
        return None
    if _COMPACT_DATE_RE.fullmatch(text):
        try:
            return datetime.strptime(text, "%Y%m%d").date().isoformat()
        except ValueError:
            return text
    return text


def normalize_record(center: str, raw: Any) -> dict[str, Any] | None:
    """Map one raw openFDA enforcement record to the normalized actor output.

    Returns None for malformed records (missing recall_number) or unknown centers.
    """
    if center not in OPENFDA_ENDPOINTS or not isinstance(raw, dict):
        return None
    recall_number = _text(raw.get("recall_number"))
    if not recall_number:
        return None
    source_url = (
        f"{OPENFDA_ENDPOINTS[center]}?search=" + quote(f'recall_number:"{recall_number}"', safe="")
    )
    return {
        "recall_number": recall_number,
        "source_center": center,
        "source_endpoint": OPENFDA_ENDPOINTS[center],
        "status": _text(raw.get("status")),
        "classification": _text(raw.get("classification")),
        "product_description": _text(raw.get("product_description")),
        "reason_for_recall": _text(raw.get("reason_for_recall")),
        "recalling_firm": _text(raw.get("recalling_firm")),
        "city": _text(raw.get("city")),
        "state": _text(raw.get("state")),
        "country": _text(raw.get("country")),
        "distribution_pattern": _text(raw.get("distribution_pattern")),
        "recall_initiation_date": _iso_date(raw.get("recall_initiation_date")),
        "report_date": _iso_date(raw.get("report_date")),
        "center_classification_date": _iso_date(raw.get("center_classification_date")),
        "event_id": _text(raw.get("event_id")),
        "product_type": _text(raw.get("product_type")),
        "source_url": source_url,
    }


def dedupe_key(center: str, record: dict[str, Any]) -> str:
    """Stable key used for in-run dedupe and charge idempotency: center + recall_number."""
    recall_number = _text(record.get("recall_number"))
    if not recall_number:
        raise ValueError("record is missing recall_number")
    return f"{center}:{recall_number.upper()}"


FetchPage = Callable[[str, str, int, int, "str | None"], Awaitable[dict[str, Any]]]
PushRecord = Callable[[dict[str, Any]], Awaitable[None]]
ChargeFn = Callable[[str, str], Awaitable[None]]
LogFn = Callable[[str], None]


def _noop_log(_message: str) -> None:
    return None


async def collect(
    cfg: RunConfig,
    fetch_page: FetchPage,
    push_record: PushRecord,
    charge: ChargeFn,
    log: LogFn = _noop_log,
) -> int:
    """Paginate openFDA, normalize, dedupe, push and charge once per new record.

    fetch_page(center, search, limit, skip, api_key) -> parsed openFDA JSON page
    push_record(record) -> persists the record (dataset push)
    charge(event_name, idempotency_key) -> bills one charge event
    """
    search = build_search(cfg)
    seen: set[str] = set()
    pushed = 0
    malformed = 0
    truncated = False

    for center in cfg.categories:
        if pushed >= cfg.max_items:
            break
        skip = 0
        center_pushed = 0
        while pushed < cfg.max_items:
            page = await fetch_page(center, search, cfg.page_size, skip, cfg.openfda_api_key)
            if not isinstance(page, dict):
                raise ValueError(f"unexpected openFDA payload for {center}: {type(page).__name__}")
            results = page.get("results") or []
            if not isinstance(results, list):
                raise ValueError(f"unexpected openFDA results for {center}: {type(results).__name__}")
            if not results:
                break
            for raw in results:
                if pushed >= cfg.max_items:
                    break
                record = normalize_record(center, raw)
                if record is None:
                    malformed += 1
                    continue
                key = dedupe_key(center, record)
                if key in seen:
                    continue
                seen.add(key)
                await push_record(record)
                await charge(RESULT_EVENT, key)
                pushed += 1
                center_pushed += 1
            if len(results) < cfg.page_size:
                break
            skip += len(results)
            if skip >= MAX_SKIP:
                truncated = True
                break
            total = ((page.get("meta") or {}).get("results") or {}).get("total")
            if isinstance(total, int) and skip >= total:
                break
        log(f"{center}: pushed {center_pushed} new record(s)")

    if malformed:
        log(f"skipped {malformed} malformed record(s) missing recall_number")
    if truncated:
        log(f"pagination cap of {MAX_SKIP} reached; narrow the date range for full coverage")
    return pushed
