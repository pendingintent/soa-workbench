# Patterns and Anti-Patterns

**Last verified: 2026-07-10.** Only currently-open issues are detailed
here; see MEMORY.md's "Resolved since last review" list for anti-patterns
that used to live in this file and have since been fixed.

## Audit Exception Swallowing Pattern

Every function in `audit.py` wraps its entire body in
`try/except Exception as e: logger.warning(...)`, e.g. `_record_arm_audit`
(lines 11-35):
```python
try:
    conn = _connect()
    cur = conn.cursor()
    cur.execute("INSERT INTO arm_audit (...) VALUES (...)", (...))
    conn.commit()
    conn.close()
except Exception as e:
    logger.warning("Failed recording arm audit: %s", e)
```
This means:
- Audit failures are invisible to callers (no re-raise, no HTTP 500)
- If the audit table is missing or corrupt, mutations succeed silently without audit trail
- Acceptable trade-off if audit is considered non-critical, but should be documented

## No Persistent Foreign Key Enforcement

`db.py`'s `_connect()` never issues `PRAGMA foreign_keys=ON`, so FK
constraints declared in `initialize_database.py` are unenforced for
all normal request handling. The only place `foreign_keys` appears at
all is `migrate_database.py`'s `_migrate_person_drop_job_title_notnull`
(~line 3155), which does:
```python
cur.executescript(
    "PRAGMA foreign_keys=OFF;"
    "BEGIN;"
    "CREATE TABLE IF NOT EXISTS person_new (...);"
    "INSERT INTO person_new SELECT ... FROM person;"
    "DROP TABLE person;"
    "ALTER TABLE person_new RENAME TO person;"
    "COMMIT;"
    "PRAGMA foreign_keys=ON;"
)
```
This toggle is scoped to that one migration's table-rebuild (SQLite's
standard "disable FKs, swap table, re-enable" dance) - it does not
change enforcement for any other connection.

## Missing `soa_id` Indexes

`initialize_database.py` has zero `CREATE INDEX` statements. Every
soa-scoped table (`matrix_cells`, `visit`, `activity`,
`activity_concept`, `arm`, `epoch`, `instances`, `timing`,
`study_cell`, ...) relies on SQLite's implicit rowid scan for
`WHERE soa_id=?` queries, which appear across the large majority of
router and generator SQL. Not measured for actual query-plan impact in
this review - flag if a performance investigation is requested.

## Dead Code: Unused Local `_get_type_code_tuple` in generate_encounters.py

`generate_encounters.py` lines 9-43 define a local
`_get_type_code_tuple`, commented "Override the definition in
usdm_utils.py". Nothing in the file calls it anymore -
`build_usdm_encounters` now pre-fetches type codes into a
`type_code_map` dict (lines 97-118) instead. Not a bug, just worth
knowing if asked to clean up dead code in the USDM generators.
