"""Offline stdlib unittest suite for the FDA Recall Signal pipeline (no network)."""
from __future__ import annotations

import sys
import unittest
from dataclasses import replace
from datetime import date
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.openfda_client import FeedError, fetch_page  # noqa: E402
from src.pipeline import (  # noqa: E402
    ACTOR_START_EVENT,
    CATEGORIES,
    NORMALIZED_FIELDS,
    RESULT_EVENT,
    InputValidationError,
    build_search,
    collect,
    dedupe_key,
    normalize_record,
    validate_input,
)

TODAY = date(2026, 12, 28)


def make_input(**overrides):
    base = {"date_from": "2026-11-01", "date_to": "2026-11-30"}
    base.update(overrides)
    return base


def raw_record(recall_number="Z-0001-2026", **overrides):
    record = {
        "recall_number": recall_number,
        "status": "Ongoing",
        "classification": "Class II",
        "product_description": "  Widgets 100 ct  ",
        "reason_for_recall": "Undeclared allergen",
        "recalling_firm": "Acme Foods LLC",
        "city": "Springfield",
        "state": "IL",
        "country": "United States",
        "distribution_pattern": "Nationwide",
        "recall_initiation_date": "20261015",
        "report_date": "20261101",
        "center_classification_date": "20261110",
        "event_id": "90001",
        "product_type": "Food",
        "recall_number_extra": "ignored",
    }
    record.update(overrides)
    return record


def page(records, total=None, skip=0):
    return {
        "meta": {"results": {"skip": skip, "limit": 100, "total": total if total is not None else len(records)}},
        "results": records,
    }


class ValidationTests(unittest.TestCase):
    def test_defaults(self):
        cfg = validate_input({}, today=TODAY)
        self.assertEqual(cfg.categories, CATEGORIES)
        self.assertEqual(cfg.date_to, TODAY)
        self.assertEqual(cfg.date_from, date(2026, 11, 28))
        self.assertEqual(cfg.max_items, 100)
        self.assertEqual(cfg.page_size, 100)
        self.assertIsNone(cfg.classification)
        self.assertIsNone(cfg.state)
        self.assertIsNone(cfg.firm)
        self.assertIsNone(cfg.openfda_api_key)

    def test_category_single_and_bad(self):
        self.assertEqual(validate_input({"category": "drug"}, today=TODAY).categories, ("drug",))
        self.assertEqual(validate_input({"category": " FOOD "}, today=TODAY).categories, ("food",))
        with self.assertRaises(InputValidationError):
            validate_input({"category": "cosmetic"}, today=TODAY)
        with self.assertRaises(InputValidationError):
            validate_input({"category": 7}, today=TODAY)

    def test_date_window_and_validation(self):
        cfg = validate_input({"date_from": "2026-01-01", "date_to": "2026-01-31"}, today=TODAY)
        self.assertEqual((cfg.date_from, cfg.date_to), (date(2026, 1, 1), date(2026, 1, 31)))
        cfg = validate_input({"date_to": "2026-03-31"}, today=TODAY)
        self.assertEqual(cfg.date_from, date(2026, 3, 1))
        for bad in ("2026/01/01", "20260101", "2026-1-1", "2026-02-30", "yesterday", 20260101):
            with self.assertRaises(InputValidationError, msg=str(bad)):
                validate_input({"date_from": bad}, today=TODAY)
        with self.assertRaises(InputValidationError):
            validate_input({"date_from": "2026-05-02", "date_to": "2026-05-01"}, today=TODAY)

    def test_classification_state_firm(self):
        self.assertEqual(validate_input({"classification": "class i"}, today=TODAY).classification, "Class I")
        self.assertEqual(validate_input({"classification": "Class III"}, today=TODAY).classification, "Class III")
        with self.assertRaises(InputValidationError):
            validate_input({"classification": "Class IV"}, today=TODAY)
        self.assertEqual(validate_input({"state": "ca"}, today=TODAY).state, "CA")
        for bad_state in ("California", "C", "C1", 12):
            with self.assertRaises(InputValidationError):
                validate_input({"state": bad_state}, today=TODAY)
        self.assertEqual(validate_input({"firm": "  Acme   Foods "}, today=TODAY).firm, "Acme Foods")
        with self.assertRaises(InputValidationError):
            validate_input({"firm": "x" * 201}, today=TODAY)
        with self.assertRaises(InputValidationError):
            validate_input({"firm": 123}, today=TODAY)

    def test_max_items_bounds(self):
        self.assertEqual(validate_input({"max_items": 1}, today=TODAY).page_size, 1)
        self.assertEqual(validate_input({"max_items": "150"}, today=TODAY).max_items, 150)
        self.assertEqual(validate_input({"max_items": 150}, today=TODAY).page_size, 100)
        for bad in (0, 1001, -5, True, 2.5, "ten", [5]):
            with self.assertRaises(InputValidationError, msg=repr(bad)):
                validate_input({"max_items": bad}, today=TODAY)

    def test_api_key_and_non_dict_input(self):
        self.assertEqual(validate_input({"openfda_api_key": "  key123 "}, today=TODAY).openfda_api_key, "key123")
        self.assertIsNone(validate_input({"openfda_api_key": "   "}, today=TODAY).openfda_api_key)
        with self.assertRaises(InputValidationError):
            validate_input(["not", "a", "dict"], today=TODAY)

    def test_build_search(self):
        cfg = validate_input(
            {"classification": "Class I", "state": "CA", "firm": 'Acme "Best" \\ Foods'},
            today=TODAY,
        )
        search = build_search(cfg)
        self.assertEqual(
            search,
            'report_date:[20261128+TO+20261228] AND classification:"Class I" AND state:"CA" '
            'AND recalling_firm:"Acme \\"Best\\" \\\\ Foods"',
        )
        plain = build_search(validate_input(make_input(), today=TODAY))
        self.assertEqual(plain, "report_date:[20261101+TO+20261130]")


class NormalizeTests(unittest.TestCase):
    def test_normalize_full_record(self):
        record = normalize_record("food", raw_record())
        self.assertIsNotNone(record)
        self.assertEqual(set(record), set(NORMALIZED_FIELDS))
        self.assertEqual(record["recall_number"], "Z-0001-2026")
        self.assertEqual(record["source_center"], "food")
        self.assertEqual(record["source_endpoint"], "https://api.fda.gov/food/enforcement.json")
        self.assertEqual(record["status"], "Ongoing")
        self.assertEqual(record["classification"], "Class II")
        self.assertEqual(record["product_description"], "Widgets 100 ct")
        self.assertEqual(record["reason_for_recall"], "Undeclared allergen")
        self.assertEqual(record["recalling_firm"], "Acme Foods LLC")
        self.assertEqual((record["city"], record["state"], record["country"]), ("Springfield", "IL", "United States"))
        self.assertEqual(record["distribution_pattern"], "Nationwide")
        self.assertEqual(record["recall_initiation_date"], "2026-10-15")
        self.assertEqual(record["report_date"], "2026-11-01")
        self.assertEqual(record["center_classification_date"], "2026-11-10")
        self.assertEqual(record["event_id"], "90001")
        self.assertIn('recall_number%3A%22Z-0001-2026%22', record["source_url"])
        self.assertTrue(record["source_url"].startswith("https://api.fda.gov/food/enforcement.json?search="))

    def test_normalize_device_and_missing_fields(self):
        raw = raw_record("Z-9999-2026")
        for key in ("city", "state", "country", "distribution_pattern", "center_classification_date"):
            raw.pop(key)
        raw["recalling_firm"] = "   "
        record = normalize_record("device", raw)
        self.assertEqual(record["source_center"], "device")
        self.assertIsNone(record["city"])
        self.assertIsNone(record["center_classification_date"])
        self.assertIsNone(record["recalling_firm"])

    def test_normalize_rejects_malformed(self):
        self.assertIsNone(normalize_record("food", raw_record(recall_number="  ")))
        self.assertIsNone(normalize_record("food", raw_record(recall_number=None)))
        self.assertIsNone(normalize_record("other", raw_record()))
        self.assertIsNone(normalize_record("food", "not a dict"))

    def test_dedupe_key(self):
        self.assertEqual(dedupe_key("food", {"recall_number": " z-0001-2026 "}), "food:Z-0001-2026")
        self.assertEqual(dedupe_key("drug", {"recall_number": "z-0001-2026"}), "drug:Z-0001-2026")
        with self.assertRaises(ValueError):
            dedupe_key("food", {})


class CollectTests(unittest.IsolatedAsyncioTestCase):
    def _harness(self, pages_by_center):
        calls = {"fetch": [], "pushed": [], "charges": [], "logs": []}

        async def fetch_page(center, search, limit, skip, api_key):
            calls["fetch"].append((center, search, limit, skip, api_key))
            queue = pages_by_center.get(center, [])
            index = sum(1 for c, *_ in calls["fetch"] if c == center) - 1
            return queue[index] if index < len(queue) else page([], total=0, skip=skip)

        async def push(record):
            calls["pushed"].append(record)

        async def charge(event_name, idempotency_key):
            calls["charges"].append((event_name, idempotency_key))

        return calls, fetch_page, push, charge

    async def test_all_categories_push_and_charge_once(self):
        pages = {
            "food": [page([raw_record("Z-0001-2026"), raw_record("Z-0002-2026")])],
            "drug": [page([raw_record("Z-0001-2026"), raw_record("Z-0003-2026")])],
            "device": [page([raw_record("Z-0004-2026")])],
        }
        calls, fetch, push, charge = self._harness(pages)
        cfg = validate_input(make_input(category="all"), today=TODAY)
        pushed = await collect(cfg, fetch, push, charge, calls["logs"].append)
        self.assertEqual(pushed, 5)
        self.assertEqual([c for c, *_ in calls["fetch"]], ["food", "drug", "device"])
        self.assertEqual(len(calls["pushed"]), 5)
        self.assertEqual(
            [(r["source_center"], r["recall_number"]) for r in calls["pushed"]],
            [
                ("food", "Z-0001-2026"),
                ("food", "Z-0002-2026"),
                ("drug", "Z-0001-2026"),
                ("drug", "Z-0003-2026"),
                ("device", "Z-0004-2026"),
            ],
        )
        self.assertEqual(
            calls["charges"],
            [
                (RESULT_EVENT, "food:Z-0001-2026"),
                (RESULT_EVENT, "food:Z-0002-2026"),
                (RESULT_EVENT, "drug:Z-0001-2026"),
                (RESULT_EVENT, "drug:Z-0003-2026"),
                (RESULT_EVENT, "device:Z-0004-2026"),
            ],
        )
        # Food query carried date range; drug and device the same search string.
        self.assertEqual(calls["fetch"][0][1], "report_date:[20261101+TO+20261130]")
        self.assertEqual(len(calls["fetch"]), 3)

    async def test_single_category_only_fetches_that_center(self):
        pages = {"drug": [page([raw_record("Z-0003-2026")])]}
        calls, fetch, push, charge = self._harness(pages)
        cfg = validate_input(make_input(category="drug"), today=TODAY)
        self.assertEqual(await collect(cfg, fetch, push, charge), 1)
        self.assertEqual([c for c, *_ in calls["fetch"]], ["drug"])

    async def test_dedupe_within_center_across_pages_and_charge_once(self):
        pages = {
            "food": [
                page([raw_record("Z-0001-2026"), raw_record("z-0001-2026")], total=3, skip=0),
                page([raw_record("Z-0001-2026"), raw_record("Z-0002-2026")], total=3, skip=2),
            ]
        }
        calls, fetch, push, charge = self._harness(pages)
        # page_size=2 so the mocked two-record pages are realistic full pages.
        cfg = replace(validate_input(make_input(category="food", max_items=100), today=TODAY), page_size=2)
        pushed = await collect(cfg, fetch, push, charge)
        self.assertEqual(pushed, 2)
        self.assertEqual([r["recall_number"] for r in calls["pushed"]], ["Z-0001-2026", "Z-0002-2026"])
        self.assertEqual(calls["charges"], [(RESULT_EVENT, "food:Z-0001-2026"), (RESULT_EVENT, "food:Z-0002-2026")])

    async def test_pagination_stops_at_total_and_uses_skip(self):
        pages = {
            "food": [
                page([raw_record("Z-0001-2026"), raw_record("Z-0002-2026")], total=3, skip=0),
                page([raw_record("Z-0003-2026")], total=3, skip=2),
            ]
        }
        calls, fetch, push, charge = self._harness(pages)
        cfg = replace(validate_input(make_input(category="food"), today=TODAY), page_size=2)
        pushed = await collect(cfg, fetch, push, charge)
        self.assertEqual(pushed, 3)
        self.assertEqual([f[3] for f in calls["fetch"]], [0, 2])
        self.assertEqual([f[2] for f in calls["fetch"]], [2, 2])

    async def test_max_items_caps_across_categories(self):
        pages = {
            "food": [page([raw_record("Z-0001-2026"), raw_record("Z-0002-2026")])],
            "drug": [page([raw_record("Z-0003-2026"), raw_record("Z-0004-2026")])],
            "device": [page([raw_record("Z-0005-2026")])],
        }
        calls, fetch, push, charge = self._harness(pages)
        cfg = validate_input(make_input(category="all", max_items=3), today=TODAY)
        pushed = await collect(cfg, fetch, push, charge)
        self.assertEqual(pushed, 3)
        self.assertEqual([r["recall_number"] for r in calls["pushed"]], ["Z-0001-2026", "Z-0002-2026", "Z-0003-2026"])
        self.assertEqual(len(calls["charges"]), 3)
        self.assertEqual([c for c, *_ in calls["fetch"]], ["food", "drug"])

    async def test_empty_results_and_malformed_records(self):
        pages = {
            "food": [page([raw_record("Z-0001-2026"), {"product_description": "no recall number"}, {"recall_number": " "}])],
            "drug": [page([], total=0)],
            "device": [page([raw_record("Z-0009-2026")])],
        }
        calls, fetch, push, charge = self._harness(pages)
        cfg = validate_input(make_input(category="all"), today=TODAY)
        pushed = await collect(cfg, fetch, push, charge, calls["logs"].append)
        self.assertEqual(pushed, 2)
        self.assertEqual([r["source_center"] for r in calls["pushed"]], ["food", "device"])
        self.assertEqual(len(calls["charges"]), 2)
        self.assertTrue(any("malformed" in line for line in calls["logs"]))

    async def test_filters_and_api_key_passed_to_fetch(self):
        pages = {c: [page([raw_record("Z-0001-2026")])] for c in CATEGORIES}
        calls, fetch, push, charge = self._harness(pages)
        cfg = validate_input(
            make_input(category="food", classification="Class I", state="ca", firm="Acme", openfda_api_key="k123"),
            today=TODAY,
        )
        await collect(cfg, fetch, push, charge)
        center, search, _limit, _skip, api_key = calls["fetch"][0]
        self.assertEqual(center, "food")
        self.assertEqual(api_key, "k123")
        self.assertIn('classification:"Class I"', search)
        self.assertIn('state:"CA"', search)
        self.assertIn('recalling_firm:"Acme"', search)


class FakeResponse:
    def __init__(self, status_code, payload=None, text=""):
        self.status_code = status_code
        self._payload = payload
        self.text = text or ("" if payload is None else str(payload))

    def json(self):
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []
        self.closed = False

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params, timeout))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def close(self):
        self.closed = True


class ClientTests(unittest.TestCase):
    def test_success_and_params(self):
        sess = FakeSession([FakeResponse(200, {"meta": {}, "results": [{"recall_number": "Z-1"}]})])
        out = fetch_page("food", "report_date:[20260101+TO+20260131]", 10, 0, "key1", session=sess)
        self.assertEqual(out["results"], [{"recall_number": "Z-1"}])
        url, params, timeout = sess.calls[0]
        self.assertEqual(url, "https://api.fda.gov/food/enforcement.json")
        self.assertEqual(params["search"], "report_date:[20260101+TO+20260131]")
        self.assertEqual((params["limit"], params["skip"], params["api_key"]), (10, 0, "key1"))
        self.assertEqual(timeout, 30.0)
        self.assertFalse(sess.closed)  # caller owns injected session

    def test_no_matches_404_is_empty_page(self):
        sess = FakeSession([FakeResponse(404, {"error": {"code": "404", "message": "No matches found!"}})])
        out = fetch_page("drug", "x", 10, 0, session=sess)
        self.assertEqual(out["results"], [])

    def test_404_without_openfda_code_raises(self):
        sess = FakeSession([FakeResponse(404, {"error": {"code": "NOT_FOUND"}})])
        with self.assertRaises(FeedError):
            fetch_page("drug", "x", 10, 0, session=sess)

    def test_429_retries_then_succeeds(self):
        sleeper = []
        sess = FakeSession([FakeResponse(429, text="slow down"), FakeResponse(200, {"results": []})])
        out = fetch_page("device", "x", 5, 0, session=sess, sleep=sleeper.append)
        self.assertEqual(out["results"], [])
        self.assertEqual(len(sess.calls), 2)
        self.assertEqual(sleeper, [1])

    def test_network_error_and_5xx_exhaust_retries(self):
        import requests

        sess = FakeSession([requests.ConnectionError("boom"), requests.ConnectionError("boom2"), requests.ConnectionError("boom3")])
        with self.assertRaises(FeedError):
            fetch_page("food", "x", 5, 0, session=sess, sleep=lambda _: None)
        self.assertEqual(len(sess.calls), 3)

        sess = FakeSession([FakeResponse(503, text="down")] * 3)
        with self.assertRaises(FeedError):
            fetch_page("food", "x", 5, 0, session=sess, sleep=lambda _: None)

    def test_400_raises_without_retry(self):
        sess = FakeSession([FakeResponse(400, {"error": {"code": "400", "message": "bad search"}})])
        with self.assertRaises(FeedError):
            fetch_page("food", "bad", 5, 0, session=sess, sleep=lambda _: None)
        self.assertEqual(len(sess.calls), 1)

    def test_invalid_arguments(self):
        with self.assertRaises(ValueError):
            fetch_page("cosmetic", "x", 5, 0, session=FakeSession([]))
        with self.assertRaises(ValueError):
            fetch_page("food", "x", 0, 0, session=FakeSession([]))
        with self.assertRaises(ValueError):
            fetch_page("food", "x", 5, -1, session=FakeSession([]))


class EventNameTests(unittest.TestCase):
    def test_event_names_match_actor_config(self):
        self.assertEqual(RESULT_EVENT, "result-found")
        self.assertEqual(ACTOR_START_EVENT, "apify-actor-start")


if __name__ == "__main__":
    unittest.main()
