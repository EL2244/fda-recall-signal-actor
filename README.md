# FDA Recall Signal (Apify actor)

Paid Apify data actor that turns the official **openFDA enforcement** feeds
(`food/enforcement.json`, `drug/enforcement.json`, `device/enforcement.json`)
into a clean, deduplicated, filterable recall feed for monitoring, risk alerts
and enrichment pipelines. No login, no API key required; `OPENFDA_API_KEY` is
optional and only raises openFDA rate limits.

## What it does

- Fetches paginated openFDA enforcement records for `food`, `drug`, `device`, or `all` (default).
- Filters by `report_date` window (default: last 30 days), `classification`, `state`, `firm`.
- Stops after `max_items` (1–1000, default 100) new records.
- Normalizes each record and dedupes by **source center + recall_number** (case-insensitive).
- Pushes one dataset item per new record with:

`recall_number`, `source_center`, `source_endpoint`, `status`, `classification`,
`product_description`, `reason_for_recall`, `recalling_firm`, `city`, `state`,
`country`, `distribution_pattern`, `recall_initiation_date`, `report_date`,
`center_classification_date`, `event_id`, `product_type`, `source_url`.

Dates are emitted as `YYYY-MM-DD`; `source_url` is a direct openFDA lookup URL
for the record's `recall_number`. Missing source fields are `null`.

## Input

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `category` | `all` / `food` / `drug` / `device` | `all` | Enforcement endpoint(s) to query |
| `date_from` | `YYYY-MM-DD` | `date_to` − 30 days | `report_date` lower bound |
| `date_to` | `YYYY-MM-DD` | today (UTC) | `report_date` upper bound |
| `classification` | `Class I` / `Class II` / `Class III` | none | Optional |
| `state` | two-letter code | none | e.g. `CA` |
| `firm` | text | none | Exact phrase against `recalling_firm` |
| `max_items` | integer 1–1000 | `100` | Hard cap on new records delivered |
| `openfda_api_key` | secret string | none | Optional; falls back to `OPENFDA_API_KEY` env var |

Invalid input (bad date format, `date_from > date_to`, out-of-range `max_items`,
unknown category, etc.) fails fast with a clear validation error before any fetch.

## Pricing rationale (pay-per-event)

Events are defined in `.actor/actor.json` under `pricing`:

| Event | Price | When |
| --- | --- | --- |
| `apify-actor-start` | **$0.001** | Once per run (covers spin-up, validation, first fetch). |
| `result-found` | **$0.0015** | Once per **new** normalized, deduplicated recall record pushed to the dataset. |

Comparison (Apify Store, checked 2026-12-28): `zinin/fda-food-recall-monitor`
charges $0.002 start + $0.0025/record (22 users), `scrapers_lat/openfda-food-recalls-scraper`
charges $0.008/result (11 users). This Actor is **40% cheaper per record than the
cheapest of them** and **81% cheaper than the most expensive**, with a smaller start fee.

Why this model:

- **Aligned with delivered value.** The raw openFDA feed is free and noisy; the
  paid value is normalized schema, dedupe, date/classification/state/firm
  filtering, pagination, and a monitored actor that runs on schedule. Users pay
  for records that actually arrive, not for scan time.
- **Empty or narrow runs are cheap.** A run with zero matching recalls costs only
  $0.001; filters that match nothing never trigger per-record fees.
- **No double billing.** `result-found` charges use
  `idempotency_key = "<center>:<RECALL_NUMBER>"`, so duplicate pages, duplicate
  recall numbers or retried charge calls inside a run bill once per unique record.
- **Predictable unit economics.** $0.0015 per record puts a 100-record default run
  at $0.151 total (about $0.376 at the 250-record level, still capped by `max_items`):
  cheaper than the comparable openFDA actors, which bill $0.252 and $0.80 for the
  same 100 records, and simple for buyers to budget.
- **Fair use of the upstream.** Without an API key openFDA allows ~240
  requests/min and 1,000 requests/day per IP; pages of 100 and 3 retry attempts
  with backoff stay well inside that. Advanced users can supply their own
  `openfda_api_key` at no extra actor charge.

Note: the same PPE pricing model/events are carried in `.actor/actor.json`; after any
edit to pricing, confirm the Console monetization tab shows Actor start $0.001 and
Recall record found $0.0015 (Apify keeps 20%, developer keeps 80%).

## Files

- `.actor/actor.json` — actor metadata, input reference, PPE monetization config.
- `.actor/input_schema.json` — Apify input schema.
- `Dockerfile`, `requirements.txt`, `.dockerignore` — `apify/actor-python:3.13` build, `python -m src`.
- `src/pipeline.py` — pure stdlib validation, search building, normalization, dedupe, collect loop.
- `src/openfda_client.py` — requests-based openFDA page fetcher (404 empty-page handling, retries on 429/5xx).
- `src/main.py`, `src/__main__.py` — Apify Python SDK 4.4 actor (`Actor.init`, `Actor.get_input`, `Actor.push_data`, explicit `Actor.charge`, `Actor.exit`).
- `tests/test_pipeline.py` — offline mocked unittest suite.
- `tools/feed_healthcheck.py` — live openFDA schema drift check (read-only, nonzero exit on drift).

## Run tests

From the actor directory:

```
python -m compileall -q src tools tests
python -m unittest discover -s tests -v
```

Live read-only healthcheck (optional, requires network):

```
python tools/feed_healthcheck.py
```
