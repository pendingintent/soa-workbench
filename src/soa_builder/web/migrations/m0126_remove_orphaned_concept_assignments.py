"""Remove DSS and CRF assignments of removed concepts (issue #447).

Removing a concept from an activity used to leave the activity's
activity_concept_dss and activity_concept_crf rows for that code.
This removes assignments whose code is no longer on the activity.
Idempotent: a second run finds nothing to remove.
"""

import logging

from ..db import _connect

logger = logging.getLogger(__name__)

_TABLES = ("activity_concept_dss", "activity_concept_crf")


def m0126_remove_orphaned_concept_assignments() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        removed = {}
        for table in _TABLES:
            cur.execute(
                f"DELETE FROM {table} WHERE NOT EXISTS"
                " (SELECT 1 FROM activity_concept ac"
                f" WHERE ac.soa_id={table}.soa_id"
                f" AND ac.activity_id={table}.activity_id"
                f" AND ac.concept_code={table}.concept_code)"
            )
            removed[table] = cur.rowcount
        conn.commit()
        if any(removed.values()):
            logger.info("m0126 removed assignments of removed concepts: %s", removed)
    finally:
        conn.close()
