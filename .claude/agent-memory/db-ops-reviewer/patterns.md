# Patterns and Anti-Patterns

**Last verified: 2026-07-10.** Only currently-open issues are detailed
here; see MEMORY.md's "Resolved since last review" list for anti-patterns
that used to live in this file and have since been fixed.

## Audit Failure Handling

`_record_audit` in `audit.py` catches exceptions so that an audit
failure never breaks the request. `_note_failure` logs it at ERROR and
increments a counter, and `tests/conftest.py` fails any test that
leaves the counter raised. In production the mutation still succeeds
without its audit row.

## No Persistent Foreign Key Enforcement

`db.py`'s `_connect()` never issues `PRAGMA foreign_keys=ON`, so FK
constraints declared in `initialize_database.py` are unenforced for
all normal request handling. The only place `foreign_keys` appears at
all is `_migrate_person_drop_job_title_notnull` in
`migrations/legacy_people_orgs.py`, which does:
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

## Dead Code: Unused Local `_get_type_code_tuple` in generate_encounters.py

`generate_encounters.py` defines a local `_get_type_code_tuple`,
commented "Override the definition in usdm_utils.py". Nothing in the
file calls it - `_build_encounters` pre-fetches type codes into a
`type_code_map` dict instead. Not a bug, just worth
knowing if asked to clean up dead code in the USDM generators.
