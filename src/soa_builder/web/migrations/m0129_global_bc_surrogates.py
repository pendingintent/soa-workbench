"""Make BC surrogates global, shared by every study (issue #467).

biomedical_concept_surrogate used to be per study: soa_id NOT NULL,
UNIQUE(surrogate_uid, soa_id), uids numbered per study. Now a
surrogate is a workbench-wide definition, like a custom concept
group; assigning it to an activity (activity_surrogate) stays per
study.

Per-study numbering let two studies use the same uid for different
surrogates. For each such uid the oldest row (lowest id) keeps it;
every other copy gets a new workbench-wide uid, and its study's
activity_surrogate rows follow. Freezes are history and are not
rewritten. Each renumbering is logged.

Then the table is rebuilt without soa_id, with UNIQUE(surrogate_uid)
and the same row ids (the audit refers to them), and
biomedical_concept_surrogate_audit is rebuilt with a nullable soa_id:
a change to a definition belongs to no single study. Idempotent.
"""

import logging

from ..db import _connect
from ..utils import get_next_bc_surrogate_uid

logger = logging.getLogger(__name__)

_DEFINITION_COLUMNS = (
    "id",
    "surrogate_uid",
    "name",
    "label",
    "description",
    "reference",
    "concept_group_uid",
)


def _columns(cur, table: str) -> dict:
    """{column name: notnull flag}; empty when table is missing."""
    return {r[1]: r[3] for r in cur.execute(f"PRAGMA table_info({table})")}


def _renumber_collisions(cur) -> list:
    """Give every copy of a uid after the oldest a new uid.

    Returns [(soa_id, old uid, new uid)].
    """
    cur.execute(
        "SELECT id, soa_id, surrogate_uid FROM biomedical_concept_surrogate ORDER BY id"
    )
    seen = set()
    collisions = []
    for row_id, soa_id, uid in cur.fetchall():
        if uid in seen:
            collisions.append((row_id, soa_id, uid))
        else:
            seen.add(uid)
    renumbered = []
    for row_id, soa_id, old_uid in collisions:
        new_uid = get_next_bc_surrogate_uid(cur)
        cur.execute(
            "UPDATE biomedical_concept_surrogate SET surrogate_uid=? WHERE id=?",
            (new_uid, row_id),
        )
        cur.execute(
            "UPDATE activity_surrogate SET surrogate_uid=?"
            " WHERE soa_id=? AND surrogate_uid=?",
            (new_uid, soa_id, old_uid),
        )
        renumbered.append((soa_id, old_uid, new_uid))
    return renumbered


def _rebuild_definition_table(cur) -> None:
    cols = ",".join(_DEFINITION_COLUMNS)
    cur.execute(
        """CREATE TABLE biomedical_concept_surrogate_new (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            surrogate_uid TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL,
            label TEXT,
            description TEXT,
            reference TEXT,
            concept_group_uid TEXT
        )"""
    )
    cur.execute(
        f"INSERT INTO biomedical_concept_surrogate_new ({cols})"
        f" SELECT {cols} FROM biomedical_concept_surrogate ORDER BY id"
    )
    cur.execute("DROP TABLE biomedical_concept_surrogate")
    cur.execute(
        "ALTER TABLE biomedical_concept_surrogate_new"
        " RENAME TO biomedical_concept_surrogate"
    )


def _rebuild_audit_table(cur) -> None:
    cols = "id, soa_id, surrogate_id, action, before_json, after_json, performed_at"
    cur.execute(
        """CREATE TABLE biomedical_concept_surrogate_audit_new (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            soa_id INTEGER,
            surrogate_id INTEGER,
            action TEXT NOT NULL,
            before_json TEXT,
            after_json TEXT,
            performed_at TEXT NOT NULL
        )"""
    )
    cur.execute(
        f"INSERT INTO biomedical_concept_surrogate_audit_new ({cols})"
        f" SELECT {cols} FROM biomedical_concept_surrogate_audit ORDER BY id"
    )
    cur.execute("DROP TABLE biomedical_concept_surrogate_audit")
    cur.execute(
        "ALTER TABLE biomedical_concept_surrogate_audit_new"
        " RENAME TO biomedical_concept_surrogate_audit"
    )
    cur.execute(
        "CREATE INDEX IF NOT EXISTS idx_biomedical_concept_surrogate_audit_soa"
        " ON biomedical_concept_surrogate_audit(soa_id)"
    )


def m0129_global_bc_surrogates() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        definition = _columns(cur, "biomedical_concept_surrogate")
        audit = _columns(cur, "biomedical_concept_surrogate_audit")
        renumbered = []
        if "soa_id" in definition:
            renumbered = _renumber_collisions(cur)
            _rebuild_definition_table(cur)
        if audit.get("soa_id"):
            _rebuild_audit_table(cur)
        conn.commit()
        for soa_id, old_uid, new_uid in renumbered:
            logger.info(
                "m0129: surrogate %s in SoA %s renumbered to %s",
                old_uid,
                soa_id,
                new_uid,
            )
    finally:
        conn.close()
