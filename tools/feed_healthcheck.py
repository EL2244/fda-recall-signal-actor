#!/usr/bin/env python3
"""Live schema healthcheck for the official openFDA enforcement endpoints.

Read-only. Probes food/drug/device enforcement endpoints and exits nonzero when
openFDA schema drift is detected (missing payload keys, renamed/removed record
fields, classification/status/date values outside known shapes, or HTTP errors).
Schedule it (cron/systemd inside WSL) to catch upstream changes before they
silently degrade the actor's normalized output.

Usage:
  python tools/feed_healthcheck.py [--sample 5] [--timeout 20] [--json]
Exit codes: 0 healthy, 1 schema drift or fetch error, 2 usage error.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ENDPOINTS = {
    "food": "https://api.fda.gov/food/enforcement.json",
    "drug": "https://api.fda.gov/drug/enforcement.json",
    "device": "https://api.fda.gov/device/enforcement.json",
}

# Fields the actor requires to be non-empty in EVERY record it normalizes.
REQUIRED_EVERY_RECORD = (
    "recall_number",
    "product_description",
    "reason_for_recall",
    "recalling_firm",
    "classification",
    "status",
    "report_date",
)

# Fields the actor maps when present: each key must still appear in the source
# schema (present in at least one sampled record).
REQUIRED_SCHEMA_KEYS = (
    "recall_number",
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
    "classification",
    "status",
    "event_id",
)

KNOWN_CLASSIFICATIONS = {"Class I", "Class II", "Class III"}
KNOWN_STATUSES = {"Ongoing", "Completed", "Terminated", "Pending"}
DATE_RE = re.compile(r"\d{8}")
# openFDA recall numbers vary by center: e.g. Z-0001-2026, D-321-2016, Z-1234-2025.
RECALL_NUMBER_RE = re.compile(r"[A-Z]-[0-9]{1,6}-[0-9]{4}")


def fetch_sample(center: str, sample: int, timeout: float, api_key: str | None) -> tuple[int, dict | None]:
    params = {"limit": str(sample)}
    if api_key:
        params["api_key"] = api_key
    url = ENDPOINTS[center] + "?" + urllib.parse.urlencode(params)
    request = urllib.request.Request(url, headers={"User-Agent": "fda-recall-signal-healthcheck/0.1"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except (urllib.error.URLError, TimeoutError, ValueError) as exc:
        return -1, {"_error": str(exc)}


def check_center(center: str, sample: int, timeout: float, api_key: str | None) -> list[str]:
    problems: list[str] = []
    status, payload = fetch_sample(center, sample, timeout, api_key)
    if status == 404 and payload is None:
        return [f"HTTP 404: endpoint not found or no records in window"]
    if status != 200 or payload is None:
        detail = ""
        if isinstance(payload, dict):
            detail = payload.get("_error", "")
        return [f"fetch failed: HTTP {status} {detail}".strip()]
    if not isinstance(payload, dict):
        return ["payload is not a JSON object"]
    meta = payload.get("meta")
    results = payload.get("results")
    if not isinstance(meta, dict) or not isinstance(results, list):
        return [f"payload shape drift: meta={type(meta).__name__} results={type(results).__name__}"]
    meta_results = meta.get("results")
    if not isinstance(meta_results, dict) or not isinstance(meta_results.get("total"), int):
        problems.append("meta.results.total missing or not an integer")
    if not results:
        problems.append("results list is empty for limit sample")
        return problems

    seen_keys: set[str] = set()
    for index, record in enumerate(results):
        if not isinstance(record, dict):
            problems.append(f"record[{index}] is not an object")
            continue
        seen_keys.update(record.keys())
        for field in REQUIRED_EVERY_RECORD:
            value = record.get(field)
            if not isinstance(value, str) or not value.strip():
                problems.append(f"record[{index}].{field} missing/empty or not a string")
        classification = record.get("classification")
        if isinstance(classification, str) and classification not in KNOWN_CLASSIFICATIONS:
            problems.append(f"record[{index}].classification unknown value {classification!r}")
        status_value = record.get("status")
        if isinstance(status_value, str) and status_value not in KNOWN_STATUSES:
            problems.append(f"record[{index}].status unknown value {status_value!r}")
        report_date = record.get("report_date")
        if isinstance(report_date, str) and not DATE_RE.fullmatch(report_date):
            problems.append(f"record[{index}].report_date not YYYYMMDD: {report_date!r}")
        recall_number = record.get("recall_number")
        if isinstance(recall_number, str) and not RECALL_NUMBER_RE.fullmatch(recall_number.strip()):
            problems.append(f"record[{index}].recall_number unexpected format: {recall_number!r}")

    missing = [key for key in REQUIRED_SCHEMA_KEYS if key not in seen_keys]
    if missing:
        problems.append("schema drift: expected keys absent from sample: " + ", ".join(missing))
    return problems


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate live openFDA enforcement schemas.")
    parser.add_argument("--sample", type=int, default=5, help="records sampled per endpoint (1-100, default 5)")
    parser.add_argument("--timeout", type=float, default=20.0, help="per-request timeout seconds (default 20)")
    parser.add_argument("--json", action="store_true", help="emit machine-readable JSON report")
    args = parser.parse_args(argv)
    if not 1 <= args.sample <= 100 or args.timeout <= 0:
        parser.error("--sample must be 1..100 and --timeout must be > 0")

    api_key = os.environ.get("OPENFDA_API_KEY", "").strip() or None
    report: dict[str, list[str]] = {}
    for center in ENDPOINTS:
        report[center] = check_center(center, args.sample, args.timeout, api_key)
    drifted = {center: problems for center, problems in report.items() if problems}

    if args.json:
        print(json.dumps({"ok": not drifted, "problems": drifted}, indent=2))
    else:
        for center, problems in report.items():
            if problems:
                print(f"DRIFT {center}: " + "; ".join(problems[:6]))
            else:
                print(f"OK {center}: schema healthy ({args.sample} records sampled)")
        print("RESULT:", "schema drift or fetch error detected" if drifted else "all endpoints healthy")
    return 1 if drifted else 0


if __name__ == "__main__":
    sys.exit(main())
