[![CI (Python)](https://github.com/pendingintent/soa-workbench/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/pendingintent/soa-workbench/actions/workflows/ci.yml?query=branch%3Amaster)
[![Deploy to Azure App Service](https://github.com/pendingintent/soa-workbench/actions/workflows/azure-deploy.yml/badge.svg?branch=master)](https://github.com/pendingintent/soa-workbench/actions/workflows/azure-deploy.yml?query=branch%3Amaster)
[![CodeQL](https://github.com/pendingintent/soa-workbench/actions/workflows/github-code-scanning/codeql/badge.svg?branch=master)](https://github.com/pendingintent/soa-workbench/actions/workflows/github-code-scanning/codeql)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

# SoA Workbench

This workspace provides a Python package `soa_builder` with APIs to create a Schedule of Activites for Clinical Studies.


## Cloning the repository
This project now includes a submodule for USDM JSON validation with the USDM_API_v4.0.0.json schema.

In order to clone the repository with the new submodule, use the command:

```bash
> git clone --recurse-submodules https://github.com/pendingintent/soa-workbench.git
```

Once the repository has been cloned locally, in order to ensure the submodule is up-to-date, use the commands:
```bash
> cd cdisc-json-validation
> git pull
# or use the command for updating all registered submodules
> git submodule update --remote
```

This will ensure the submodule is always up-to-date.


## Installation
**Prerequisite: Python 3.11 or newer.** On macOS the built-in
`python3` is 3.9, which is too old. Install a newer one with
Homebrew (`brew install python@3.13`), from python.org, or use
`uv venv --python 3.13` in place of the `venv` step below.

Recommended: editable install for development.
```bash
> python3 -m venv .venv
> source .venv/bin/activate
> pip install --upgrade pip
> pip install -r requirements.txt
> pre-commit install
> pre-commit run --all-files
```

## Configuration

All runtime settings are controlled through `config.env` in the project root.
The file is loaded automatically at startup via python-dotenv.

Edit `config.env` before starting the server:

```ini
# Server
SOA_BUILDER_HOST=0.0.0.0
SOA_BUILDER_PORT=8008

# Database (relative to working directory)
SOA_BUILDER_DB=soa_builder_web.db

# Logging — set to 1 for DEBUG output
SOA_BUILDER_DEBUG=0

# Output directory for normalized SOA files
SOA_BUILDER_NORMALIZED_ROOT=normalized

# CDISC Library Cosmos v2 API base URL
CDISC_BC_API_BASE_URL=https://api.library.cdisc.org/api/cosmos/v2

# Set to 1 to skip all remote CDISC Library API calls (offline mode)
CDISC_SKIP_REMOTE=0

# Cache TTL in seconds for all CDISC Library API responses (default: 1 hour)
SOA_BUILDER_CACHE_TTL=3600

# HTTP timeout in seconds for outbound CDISC Library API requests
CDISC_REQUEST_TIMEOUT=15

# Set to 0 to disable eager BCP property loading at startup
SOA_EAGER_BCP_POPULATION=1
```

> **CDISC API credentials** — `CDISC_API_KEY` and `CDISC_SUBSCRIPTION_KEY` are
> secrets and must **not** be placed in `config.env`. Set them in your shell
> environment instead:
>
> ```bash
> export CDISC_API_KEY=your-key-here
> ```
>
> The server will pick them up automatically via the process environment.

### Full settings reference

| Variable | Default | Description |
|---|---|---|
| `SOA_BUILDER_HOST` | `0.0.0.0` | IP address the server binds to |
| `SOA_BUILDER_PORT` | `8008` | TCP port the server listens on |
| `SOA_BUILDER_DB` | `soa_builder_web.db` | SQLite database file path |
| `SOA_BUILDER_DEBUG` | `0` | Set `1` for DEBUG-level logging |
| `SOA_BUILDER_NORMALIZED_ROOT` | `normalized` | Root dir for normalized SOA output |
| `CDISC_BC_API_BASE_URL` | `https://api.library.cdisc.org/api/cosmos/v2` | CDISC Cosmos v2 API base URL |
| `CDISC_SKIP_REMOTE` | `0` | Set `1` to skip remote CDISC API calls |
| `CDISC_CONCEPTS_JSON` | _(empty)_ | Override biomedical concepts (JSON file path or inline JSON) |
| `CDISC_SDTM_SPECIALIZATIONS_JSON` | _(empty)_ | Override SDTM specializations (JSON file path or inline JSON) |
| `SOA_BUILDER_CACHE_TTL` | `3600` | Cache TTL (seconds) for all CDISC API responses |
| `CDISC_REQUEST_TIMEOUT` | `15` | HTTP timeout (seconds) for CDISC Library API requests |
| `SOA_EAGER_BCP_POPULATION` | `1` | Set `0` to enable lazy BCP property loading |
| `CDISC_API_KEY` | _(shell env)_ | CDISC Library API key — set in shell, not `config.env` |
| `CDISC_SUBSCRIPTION_KEY` | _(shell env)_ | CDISC Library subscription key — set in shell, not `config.env` |

### Configurable CT codelist codes (dropdowns)

Many dropdowns in the UI (Epoch Type, Arm Type, Role Type, Timing Type,
etc.) present CDISC controlled terminology preferred terms while storing
the underlying codelist C-code in the database. The C-code that backs
each dropdown is itself configurable via `config.env` — edit the value
and restart the server to point that dropdown at an alternate/custom
codelist. Defaults are read by
[`src/soa_builder/web/codelist_config.py`](src/soa_builder/web/codelist_config.py).

```ini
CODELIST_EPOCH_TYPE=C99079
CODELIST_ARM_TYPE=C174222
CODELIST_ARM_DATA_ORIGIN_TYPE=C188727
CODELIST_ROLE_TYPE=C215480
CODELIST_ORGANIZATION_TYPE=C188724
CODELIST_AMENDMENT_REASON=C207415
CODELIST_AMENDMENT_IMPACT_TYPE=C215481
CODELIST_GEOGRAPHIC_SCOPE_TYPE=C207412
CODELIST_GOVERNANCE_DATE_TYPE=C207413
CODELIST_STUDY_TITLE_TYPE=C207419
CODELIST_INTERVENTION_ROLE=C207417
CODELIST_INTERVENTION_TYPE=C99078
CODELIST_INTERVENTION_UNIT=C66781
CODELIST_OBJECTIVE_LEVEL=C188725
CODELIST_ENDPOINT_LEVEL=C188726
CODELIST_ENCOUNTER_ENVIRONMENTAL_SETTING=C127262
CODELIST_ENCOUNTER_CONTACT_MODE=C171445
CODELIST_TIMING_TYPE=C201264
CODELIST_TIMING_RELATIVE_TO_FROM=C201265
```

| Variable | Default | Dropdown / feature |
|---|---|---|
| `CODELIST_EPOCH_TYPE` | `C99079` | Epoch Type |
| `CODELIST_ARM_TYPE` | `C174222` | Arm Type |
| `CODELIST_ARM_DATA_ORIGIN_TYPE` | `C188727` | Arm Data Origin Type |
| `CODELIST_ROLE_TYPE` | `C215480` | Study Role Type |
| `CODELIST_ORGANIZATION_TYPE` | `C188724` | Organization Type |
| `CODELIST_AMENDMENT_REASON` | `C207415` | Amendment Reason |
| `CODELIST_AMENDMENT_IMPACT_TYPE` | `C215481` | Amendment Impact Type |
| `CODELIST_GEOGRAPHIC_SCOPE_TYPE` | `C207412` | Geographic Scope Type |
| `CODELIST_GOVERNANCE_DATE_TYPE` | `C207413` | Governance Date Type |
| `CODELIST_STUDY_TITLE_TYPE` | `C207419` | Study Title Type |
| `CODELIST_INTERVENTION_ROLE` | `C207417` | Study Intervention Role |
| `CODELIST_INTERVENTION_TYPE` | `C99078` | Study Intervention Type |
| `CODELIST_INTERVENTION_UNIT` | `C66781` | Study Intervention Dose Unit |
| `CODELIST_OBJECTIVE_LEVEL` | `C188725` | Objective Level |
| `CODELIST_ENDPOINT_LEVEL` | `C188726` | Endpoint Level |
| `CODELIST_ENCOUNTER_ENVIRONMENTAL_SETTING` | `C127262` | Encounter Environmental Setting |
| `CODELIST_ENCOUNTER_CONTACT_MODE` | `C171445` | Encounter Contact Mode |
| `CODELIST_TIMING_TYPE` | `C201264` | Timing Type |
| `CODELIST_TIMING_RELATIVE_TO_FROM` | `C201265` | Timing Relative To/From |

> These codes identify which CDISC CT *codelist* populates a dropdown's
> options — they are unrelated to `CDISC_API_KEY`/`CDISC_SUBSCRIPTION_KEY`
> (API credentials) or `CDISC_CONCEPTS_JSON` (Biomedical Concept overrides).

---

## Start web server
```bash
soa-builder-web  # starts uvicorn on the host/port set in config.env
```

Or manually:
```bash
uvicorn soa_builder.web.app:app --reload --port 8008
```
HTML UI:
- Open http://localhost:8008/ in a browser (or the port set in `config.env`).
- Create a new Schedule of Activities for a study or access an existing one.
	- When a study is chosen, additional navigation links are available in the navigation menu that are unique to the Study context.
	- More options and parameters for configuring the USDM classes are available through these navigation links.
- Add Scheduled Activity instances (columns) and activities (rows) to create an SoA matrix on the edit page for a Study; click cells to toggle status (blank -> X -> blank). 'O' values are not surfaced in the UI; clearing removes the cell row.
 - Use export buttons (to be added) for XLSX output of the Matrix.
- View avialable biomedical concepts via the "Biomedical Concepts" navigation link to render a table of concept codes, titles and API links (cached; force refresh available).
- View available data set specializations via the "SDTM Dataset Specializations" navigation link to render a table of specializations and API links to view associated concepts (cached; force refresh available). 

CDISC Library API Access:
- The concepts list and detail pages call the CDISC Library API.
- Set one (or both) of: `CDISC_SUBSCRIPTION_KEY`, `CDISC_API_KEY`.
- The server will send all of these headers when possible:
	- `Ocp-Apim-Subscription-Key: <key>`
	- `Authorization: Bearer <key>` (when `CDISC_API_KEY` provided)
	- `api-key: <key>` (legacy fallback)
- If only one key is defined it is reused across header variants.
- Directly opening the API URL in the browser will 401 because the browser does not attach the required headers; use the internal detail page or an API client (curl/Postman) with the headers above.

## Development & Testing
Run unit tests:
```bash
pytest
```

### Test database
- Tests run against a separate SQLite file to avoid touching your local/prod data.
- Default path: `soa_builder_web_tests.db` in the repo root. Override with env var `SOA_BUILDER_DB`.
- A pytest session fixture removes any stale test DB/WAL/SHM files at start to prevent I/O errors.
- Manually clear the test DB before a run if needed:
```bash
rm -f soa_builder_web_tests.db soa_builder_web_tests.db-wal soa_builder_web_tests.db-shm
```

> **Full API Documentation**: See `README_endpoints.md` for complete endpoint reference with curl examples, request/response schemas, and usage patterns.
>
> **Endpoint Catalog**: See `docs/api_endpoints.csv` for sortable/filterable list of all 165+ endpoints.

## USDM Export
Export USDM-compliant JSON for integration with external systems:
```bash
# Use the USDM generator scripts directly
python -m usdm.generate_usdm 1 -o study_usdm.json
python -m usdm.generate_activities 1 -o activities.json
python -m usdm.generate_encounters 1 -o encounters.json
python -m usdm.generate_study_epochs 1 -o epochs.json
# See src/usdm/ for all generator scripts
```

---

## MCP Server

The workbench ships an [MCP (Model Context Protocol)](https://modelcontextprotocol.io/) server that exposes SoA data as tools for Claude agents. This enables workflows such as "analyze this protocol PDF and populate the visit schedule" without copy-paste.

### Setup

The server is registered in `.mcp.json` and starts automatically when Claude Code loads the project. Confirm it is listed with `/mcp` in a Claude session.

The `soa-mcp` command is installed alongside `soa-builder-web`:

```bash
pip install -e .
soa-mcp   # starts the MCP stdio server (for manual testing)
```

The server reads `SOA_BUILDER_DB` from the environment (falls back to `soa_builder_web.db`). No web server needs to be running — it accesses the SQLite database directly.

### Available Tools (11)

| Tool | Description |
|------|-------------|
| `list_soas` | List all Schedules of Activities |
| `create_soa` | Create a new SoA; returns `soa_id` |
| `get_soa` | Get SoA metadata by id |
| `list_visits` | List visit definitions ordered by `order_index` |
| `create_visit` | Add a visit (name, label, type) |
| `list_activities` | List activities ordered by `order_index` |
| `create_activity` | Add an activity (name, label, description) |
| `assign_instance_activity` | Mark an activity at a ScheduledActivityInstance; use `get_soa_matrix` for ids |
| `get_soa_matrix` | Return the visits × activities grid (instances, activities, cells) |
| `get_usdm_json` | Generate a USDM component as JSON (`full`, `encounters`, `activities`, `biomedical_concepts`, etc.) |
| `get_define_json` | Generate a Define-JSON document (requires `sdtmct` date and `CDISC_API_KEY`) |

### Configuration

The repo's `.mcp.json` registers the server with paths relative to the
repo root, so it works after cloning once the venv exists:

```json
"soa-workbench": {
  "command": ".venv/bin/soa-mcp",
  "args": [],
  "env": {
    "SOA_BUILDER_DB": "${SOA_BUILDER_DB:-soa_builder_web.db}"
  }
}
```

Export `SOA_BUILDER_DB` before starting Claude Code to point the
server at a different database.

`.mcp.json` also registers `core-mcp` (CDISC CORE rules). It expects
`core-mcp-server` and `cdisc-rules-engine` checked out next to this
repo; set `CORE_MCP_DIR` and `CORE_DIR` (absolute paths) to use other
locations.

---

## Architecture Notes
- **Database**: SQLite with WAL mode (production) or DELETE mode (tests)
- **Test Isolation**: Tests use `soa_builder_web_tests.db` (set via `SOA_BUILDER_DB` env var)
- **Production Config**: Set `SOA_BUILDER_DB` environment variable for persistent DB path
- **USDM Generators**: Python scripts in `src/usdm/` transform database state → USDM JSON artifacts


