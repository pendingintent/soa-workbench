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
a change to a definition belongs to no single study. Both rebuilt
tables keep their AUTOINCREMENT sequence, so no deleted row's id is
issued again (#475). Everything runs in one transaction, so a failure
leaves the database as it was and the next boot retries cleanly.
Idempotent.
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


def _sequence(cur, table: str) -> int:
    """The table's AUTOINCREMENT sequence (0 when it has none)."""
    cur.execute("SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
    row = cur.fetchone()
    return row[0] if row else 0


def _carry_sequence(cur, old_table: str, new_table: str, floor: int = 0) -> None:
    """Give new_table old_table's AUTOINCREMENT sequence (at least
    floor), so the rebuild never lets a deleted row's id be issued
    again (#475).

    Copying rows with explicit ids only moves the sequence up to the
    highest copied id, which is below the old sequence when the newest
    rows were deleted. Call after the copy and before the old table is
    dropped. ALTER TABLE ... RENAME carries the sequence to the new name.
    """
    seq = max(_sequence(cur, old_table), _sequence(cur, new_table), floor)
    cur.execute("DELETE FROM sqlite_sequence WHERE name=?", (new_table,))
    if seq:
        cur.execute(
            "INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (new_table, seq)
        )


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
    # The audit names surrogates by row id, so no id it mentions may
    # be issued again, even one the old sequence had fallen below.
    cur.execute("SELECT MAX(surrogate_id) FROM biomedical_concept_surrogate_audit")
    _carry_sequence(
        cur,
        "biomedical_concept_surrogate",
        "biomedical_concept_surrogate_new",
        cur.fetchone()[0] or 0,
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
    _carry_sequence(
        cur,
        "biomedical_concept_surrogate_audit",
        "biomedical_concept_surrogate_audit_new",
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
        if "soa_id" not in definition and not audit.get("soa_id"):
            return
        # One transaction for everything below, DDL included: in the
        # sqlite3 module's legacy mode a CREATE TABLE with no
        # transaction open commits on its own, so a later failure left
        # *_new behind and every retry failed on it (#475). Closing
        # without a commit rolls it all back.
        cur.execute("BEGIN IMMEDIATE")
        # Clear what a failed run of the old code may have left.
        cur.execute("DROP TABLE IF EXISTS biomedical_concept_surrogate_new")
        cur.execute("DROP TABLE IF EXISTS biomedical_concept_surrogate_audit_new")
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
