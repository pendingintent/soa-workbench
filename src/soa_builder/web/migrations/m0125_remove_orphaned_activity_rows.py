"""Remove rows left behind by activity deletes (issue #444).

Before delete_activity_cascade, deleting an activity could leave rows
in the tables that refer to it. This removes rows whose activity no
longer exists in the same study, and the biomedical concepts that
leaves unused. Idempotent: a second run finds nothing to remove.
"""

import logging

from ..db import _connect

logger = logging.getLogger(__name__)

_BY_ID = ("matrix_cells", "activity_concept_dss", "activity_concept_crf")
_BY_UID = ("activity_surrogate", "activity_grouping_extension")


def m0125_remove_orphaned_activity_rows() -> None:
    from ..services.concepts import _delete_activity_concepts

    conn = _connect()
    try:
        cur = conn.cursor()
        removed = {}
        for table in _BY_ID:
            cur.execute(
                f"DELETE FROM {table} WHERE activity_id IS NOT NULL AND NOT EXISTS"
                " (SELECT 1 FROM activity a"
                f" WHERE a.id={table}.activity_id AND a.soa_id={table}.soa_id)"
            )
            removed[table] = cur.rowcount
        for table in _BY_UID:
            cur.execute(
                f"DELETE FROM {table} WHERE NOT EXISTS (SELECT 1 FROM activity a"
                f" WHERE a.activity_uid={table}.activity_uid"
                f" AND a.soa_id={table}.soa_id)"
            )
            removed[table] = cur.rowcount
        # Through _delete_activity_concepts, so the concepts these rows
        # leave unused are cleaned up (and audited) too.
        removed["activity_concept"] = _delete_activity_concepts(
            cur,
            "activity_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM activity a"
            " WHERE a.id=activity_concept.activity_id"
            " AND a.soa_id=activity_concept.soa_id)",
            (),
        )
        conn.commit()
        if any(removed.values()):
            logger.info("m0125 removed rows of deleted activities: %s", removed)
    finally:
        conn.close()
