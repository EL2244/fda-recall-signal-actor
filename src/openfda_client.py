"""Thin sync HTTP client for the official openFDA enforcement endpoints."""
from __future__ import annotations

import time
from typing import Any, Callable

import requests

from .pipeline import CATEGORIES, OPENFDA_ENDPOINTS

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
MAX_ATTEMPTS = 3


class FeedError(RuntimeError):
    """openFDA returned an unexpected response after retries."""


def fetch_page(
    center: str,
    search: str,
    limit: int,
    skip: int,
    api_key: str | None = None,
    *,
    timeout: float = 30.0,
    session: Any = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Fetch one page of openFDA enforcement results.

    openFDA answers 404 with {"error": {"code": "404", "message": "No matches found!"}}
    when a valid query matches nothing; that is normalized to an empty page.
    """
    if center not in CATEGORIES:
        raise ValueError(f"unknown center: {center!r}")
    if not 1 <= limit <= 1000 or skip < 0:
        raise ValueError(f"invalid pagination limit={limit} skip={skip}")
    sleep_fn = sleep or time.sleep
    owns_session = session is None
    sess = session or requests.Session()
    params: dict[str, Any] = {"search": search, "limit": limit, "skip": skip}
    if api_key:
        params["api_key"] = api_key
    last_error = "no attempt made"
    try:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                resp = sess.get(OPENFDA_ENDPOINTS[center], params=params, timeout=timeout)
            except requests.RequestException as exc:
                last_error = f"network error: {exc}"
                if attempt < MAX_ATTEMPTS:
                    sleep_fn(min(2 ** (attempt - 1), 4))
                continue
            if resp.status_code == 200:
                try:
                    payload = resp.json()
                except ValueError as exc:
                    raise FeedError(f"openFDA {center} returned non-JSON 200 response: {exc}") from exc
                if not isinstance(payload, dict) or not isinstance(payload.get("results", []), list):
                    raise FeedError(f"openFDA {center} returned unexpected payload shape")
                return payload
            if resp.status_code == 404:
                try:
                    body = resp.json()
                except ValueError:
                    body = {}
                error = body.get("error") if isinstance(body, dict) else None
                code = str(error.get("code", "")) if isinstance(error, dict) else ""
                if code == "404":
                    return {"meta": {"results": {"total": 0}}, "results": []}
                raise FeedError(f"openFDA {center} HTTP 404: {resp.text[:200]}")
            if resp.status_code in RETRYABLE_STATUS:
                last_error = f"HTTP {resp.status_code}"
                if attempt < MAX_ATTEMPTS:
                    sleep_fn(min(2 ** (attempt - 1), 4))
                continue
            raise FeedError(f"openFDA {center} HTTP {resp.status_code}: {resp.text[:200]}")
        raise FeedError(f"openFDA {center} failed after {MAX_ATTEMPTS} attempts: {last_error}")
    finally:
        if owns_session:
            sess.close()
