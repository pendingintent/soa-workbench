"""Add concept_group_audit for changes to concept groups (issue #441).

Concept groups are shared across the workbench, so this table has no
soa_id: it records what happened to the group itself. What a change
did to each study is recorded in that study's own audit tables.
Deleting a study leaves these rows in place.
"""

from ..db import _connect


def m0124_concept_group_audit() -> None:
    conn = _connect()
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS concept_group_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                concept_group_id INTEGER,
                concept_group_uid TEXT NOT NULL,
                action TEXT NOT NULL,
                before_json TEXT,
                after_json TEXT,
                performed_at TEXT NOT NULL
            )"""
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_concept_group_audit_group"
            " ON concept_group_audit(concept_group_id)"
        )
        conn.commit()
    finally:
        conn.close()
