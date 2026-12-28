"""Apify Actor entrypoint for FDA Recall Signal (Apify Python SDK 4.4)."""
from __future__ import annotations

import asyncio
import os

from apify import Actor

from .openfda_client import fetch_page
from .pipeline import ACTOR_START_EVENT, collect, validate_input


async def main() -> None:
    await Actor.init()
    try:
        raw_input = await Actor.get_input() or {}
        if not isinstance(raw_input, dict):
            raise ValueError("Actor input must be a JSON object")
        merged = dict(raw_input)
        env_key = os.environ.get("OPENFDA_API_KEY", "").strip()
        if not merged.get("openfda_api_key") and env_key:
            merged["openfda_api_key"] = env_key
        cfg = validate_input(merged)

        run_id = getattr(Actor, "actor_run_id", None) or "run"
        try:
            await Actor.charge(event_name=ACTOR_START_EVENT, idempotency_key=f"actor-start-{run_id}")
        except Exception as exc:  # noqa: BLE001 - charging must not block data delivery
            Actor.log.warning(f"Failed to charge {ACTOR_START_EVENT}: {exc}")

        async def fetch(center: str, search: str, limit: int, skip: int, api_key: str | None):
            return await asyncio.to_thread(fetch_page, center, search, limit, skip, api_key)

        async def push(record: dict) -> None:
            await Actor.push_data(record)

        async def charge(event_name: str, idempotency_key: str) -> None:
            await Actor.charge(event_name=event_name, idempotency_key=idempotency_key)

        pushed = await collect(
            cfg,
            fetch_page=fetch,
            push_record=push,
            charge=charge,
            log=Actor.log.info,
        )
        Actor.log.info(
            f"FDA Recall Signal finished: {pushed} new record(s) from "
            f"{', '.join(cfg.categories)} ({cfg.date_from.isoformat()}..{cfg.date_to.isoformat()})"
        )
    finally:
        await Actor.exit()


if __name__ == "__main__":
    asyncio.run(main())
