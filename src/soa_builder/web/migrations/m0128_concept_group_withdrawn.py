"""Mark CDISC concept groups withdrawn upstream (issue #455).

Adds concept_group.withdrawn_at. The CDISC sync now keeps a group
whose value disappears upstream while a study still uses it, with
withdrawn_at set, instead of deleting it and leaving the study rows
pointing at nothing.

Before this, the sync did delete such groups. For each ``cdisc:``
uid a study row still refers to with no concept_group row, this adds
a withdrawn placeholder group (scheme and value ids parsed from the
uid), so the activity shows it and it can be removed. Idempotent.
"""

import logging
from datetime import datetime, timezone

from ..db import _connect
from ..utils import CONCEPT_GROUP_UID_TABLES

logger = logging.getLogger(__name__)


def m0128_concept_group_withdrawn() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        columns = {r[1] for r in cur.execute("PRAGMA table_info(concept_group)")}
        if "withdrawn_at" not in columns:
            cur.execute("ALTER TABLE concept_group ADD COLUMN withdrawn_at TEXT")
        dangling = set()
        for table in CONCEPT_GROUP_UID_TABLES:
            if table == "concept_group":
                continue
            cur.execute(
                f"SELECT DISTINCT t.concept_group_uid FROM {table} t"
                " WHERE t.concept_group_uid LIKE 'cdisc:%' AND NOT EXISTS"
                " (SELECT 1 FROM concept_group g"
                " WHERE g.concept_group_uid=t.concept_group_uid)"
            )
            dangling.update(r[0] for r in cur.fetchall())
        now = datetime.now(timezone.utc).isoformat()
        for uid in sorted(dangling):
            parts = uid.split(":", 2)
            scheme_id = parts[1] if len(parts) == 3 else None
            value_id = parts[2] if len(parts) == 3 else None
            cur.execute(
                "INSERT INTO concept_group (concept_group_uid, name, source,"
                " cdisc_scheme_id, cdisc_value_id, withdrawn_at)"
                " VALUES (?,?,'cdisc',?,?,?)",
                (uid, value_id or uid, scheme_id, value_id, now),
            )
        conn.commit()
        if dangling:
            logger.info(
                "m0128 added withdrawn placeholder groups: %s", sorted(dangling)
            )
    finally:
        conn.close()
