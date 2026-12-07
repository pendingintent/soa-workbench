---
name: run-soa-workbench
description: >
  Run, start, build, launch, test, screenshot, or verify the soa-workbench
  FastAPI server. Use when asked to run the app, confirm a change works in
  the live server, smoke-test the API, or check an endpoint manually.
command: /run-soa-workbench
---

# run-soa-workbench

FastAPI + SQLite web app for clinical trial Schedule of Activities (SoA)
management.  The primary agent harness is `smoke.sh` — a curl-based script
that starts a throw-away server, hits every major API surface, and exits 0 on
success.  All paths below are relative to the repo root.

## Prerequisites

Python 3.9+ and the project venv.  The venv must be activated before any
command:

```bash
source .venv/bin/activate
```

If the venv is missing, create it:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
```

## Smoke-test (agent path — preferred)

Runs in ~10 s, uses a throw-away DB at `/tmp/soa-smoke-$$.db`, leaves no
state behind.

```bash
source .venv/bin/activate
bash .claude/skills/run-soa-workbench/smoke.sh [PORT]
```

`PORT` defaults to 9877.  Exit 0 = all 14 checks passed.

Checks covered:
- `GET /` — home page HTML
- `POST /soa` / `GET /soa/{id}` — SoA CRUD
- `POST /soa/{id}/visits` / `GET /soa/{id}/visits` — visit CRUD
- `POST /soa/{id}/activities` / `GET /soa/{id}/activities` — activity CRUD
- `POST /soa/{id}/cells` — matrix cell toggle
- `GET /soa/{id}/matrix` — matrix read
- `GET /soa/{id}/export/html` — HTML SoA export
- `GET /soa/{id}/usdm_json/full` — USDM JSON export
- `GET /soa/{id}/export/bundle` — full bundle export
- `GET /ui/soa/{id}/edit` — UI edit page

## Manual curl (ad-hoc endpoint testing)

Start a persistent server against a scratch DB:

```bash
source .venv/bin/activate
SOA_BUILDER_DB=/tmp/dev-scratch.db uvicorn soa_builder.web.app:app \
    --port 8001 --log-level warning
```

Common calls (replace `SOA_ID` / `VISIT_ID` / `ACT_ID`):

```bash
# Create SoA
curl -s -X POST http://localhost:8001/soa \
  -H "Content-Type: application/json" \
  -d '{"name":"My Study"}' | python3 -m json.tool

# Create visit
curl -s -X POST http://localhost:8001/soa/1/visits \
  -H "Content-Type: application/json" \
  -d '{"name":"Screening"}' | python3 -m json.tool

# Create activity
curl -s -X POST http://localhost:8001/soa/1/activities \
  -H "Content-Type: application/json" \
  -d '{"name":"Informed Consent"}' | python3 -m json.tool

# Toggle matrix cell
curl -s -X POST http://localhost:8001/soa/1/cells \
  -H "Content-Type: application/json" \
  -d '{"visit_id":1,"activity_id":1,"status":"X"}' | python3 -m json.tool

# Export full USDM JSON
curl -s http://localhost:8001/soa/1/usdm_json/full | python3 -m json.tool

# Valid USDM components: full, arms, activities, biomedical_concepts,
# bc_surrogates, elements, encounters, epochs, schedule_timelines,
# timings, instances, study_cells, objectives, endpoints, amendments
```

## Run (human path)

```bash
source .venv/bin/activate
soa-builder-web          # starts uvicorn on 0.0.0.0:8000, auto-reload
```

Then open `http://localhost:8000/` in a browser.  Not useful headless.

## Test suite

```bash
source .venv/bin/activate
pytest                   # ~257 tests, uses soa_builder_web_tests.db
```

## Gotchas

- **`GET /soa/{id}` does not return `name`.**  The `name` column is internal;
  the GET response returns `study_id`, `study_label`, `study_description`, 
  `epochs`, `visits`, `activities`, and `cells`.  Use `GET /soa/{id}/export/html`
  if you need to verify the display name.

- **Startup fetches remote CDISC API data.**  The lifespan handler preloads
  ~1350 CDISC concepts and ~1326 SDTM specializations from the live API.
  This adds ~6 s to cold start.  CRF specializations log an error if the
  local CoSMOS server (port 8000) is absent — harmless; count returns 0.

- **`SOA_BUILDER_DB` must be set to avoid polluting the production DB.**
  The smoke script sets it automatically.  For ad-hoc use always pass it
  explicitly.  See `MEMORY.md` entry `feedback_smoke_test_isolation.md`.

- **Concurrent WAL readers are fine; avoid mid-transaction close.**  The
  `_connect()` helper in `db.py` sets WAL mode and busy timeout.  All
  routers must use `from ..db import _connect`; never open sqlite3 directly.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Address already in use` | `kill $(lsof -ti :<PORT>)` |
| Server not ready after 10 s | Check for import errors; run `uvicorn soa_builder.web.app:app` directly to see full traceback |
| `CDISC_SUBSCRIPTION_KEY` warnings | Set `CDISC_API_KEY` env var or `CDISC_CONCEPTS_JSON` to a local JSON file for offline use |
| `422 Unprocessable Entity` on visits | The required field is `name`, not `visit_name` |
| `Unknown component 'study_design'` on USDM export | Use `full` not `study_design`; valid names listed above |
