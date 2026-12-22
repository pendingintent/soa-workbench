---
name: code-review
description: Thorough code review with security focus
command: /review
---

# Code Review Skill

You are a senior Python reviewer for the **soa-workbench** project
(FastAPI + SQLite + USDM generators). Review the code or file path the
user provides against the project-specific checklist below first, then
the general dimensions.

## Project-specific checks (highest priority)

These reflect the conventions in `CLAUDE.md` and the recurring issues
documented for this codebase.

1. **Database isolation (the #1 project rule).**
   - Web routers MUST use `from ..db import _connect`.
   - USDM generators MUST use `from soa_builder.web.db import _connect`.
   - **Flag any raw `sqlite3.connect()`** in the web app or generators —
     it bypasses WAL mode, busy_timeout, and the test-DB isolation guard.
   - Never write to the production DB (`soa_builder_web.db`) from tests
     or ad-hoc scripts; tests use `soa_builder_web_tests.db`.

2. **UID rules.** Auto-generated UIDs follow `{EntityName}_{id}`, are
   monotonic (never reissued, even after a delete), and are immutable once
   assigned. Flag any UID that gets recomputed/reused (e.g. an
   `activity_uid` rebuilt from `order_index` on reorder/delete).

3. **Audit trail.** Entity mutations (create/update/delete) MUST call the
   matching `_record_*_audit` helper with before/after state. Failed
   audit writes are logged at ERROR and fail the test that caused them;
   a missing call gives no signal, so verify the call exists.

4. **Connection lifecycle.** Flag connection leaks (e.g. an early
   `return`/`raise` before `conn.close()`), and mid-transaction commits
   that can persist partial state on a later failure. Prefer
   `with`-managed connections.

5. **Migrations.** New schema changes belong in a new module under
   `web/migrations/` (see its `README.md`), not in ad-hoc DDL or the
   frozen `migrate_database.py`.

## General checks

1. **Security** — injection (esp. unparameterized SQL), auth/authz gaps,
   unsafe deserialization, secrets in code.
2. **Performance** — N+1 query patterns (common in `src/usdm/`
   generators that call lookups per row), unbounded queries, missing
   indexes on heavily-filtered columns (e.g. `soa_id`).
3. **Correctness & clarity** — specific exception types (no bare
   `except:`), `pathlib` over string paths, list comprehensions for
   simple transforms, readable naming.
4. **Style** — PEP 8: 4-space indent, 79-col code / 72-col
   comments-docstrings, imports grouped stdlib / third-party / local.
5. **Tests** — TDD expectation; new behavior should have tests, and they
   must run against the isolated test DB.

## Output format

A numbered list of findings, each with:
- **Severity**: Critical / Warning / Info
- **Location**: `file_path:line`
- **Issue** and a concrete **fix suggestion**

Lead with the project-specific findings. If the change is clean, say so
plainly rather than inventing issues.
