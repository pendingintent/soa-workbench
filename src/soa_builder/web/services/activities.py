"""Delete an activity and everything that refers to it (issue #444).

Every path that deletes activities goes through
delete_activity_cascade, so no table is left pointing at an activity
that no longer exists. Rollback is the exception: snapshot_policy.py
decides what it does with each of these tables.
"""

import logging
from typing import Optional

from ..audit import _record_activity_audit

logger = logging.getLogger(__name__)

# Tables keyed on the integer activity.id (activity_concept is
# handled separately, so unused concepts are cleaned up).
ACTIVITY_ID_TABLES = ("matrix_cells", "activity_concept_dss", "activity_concept_crf")
# Tables keyed on the immutable activity_uid.
ACTIVITY_UID_TABLES = ("activity_surrogate", "activity_grouping_extension")


def delete_activity_cascade(cur, soa_id: int, activity_id: int) -> Optional[dict]:
    """Delete the activity and every row that refers to it, in the
    caller's transaction, and audit the delete.

    Returns the audited before state, or None when the activity is
    not in this study. The audit records the activity's uid and the
    concepts and surrogates that went with it.
    """
    from .concepts import _delete_activity_concepts

    cur.execute(
        "SELECT id, activity_uid, name, label, description, order_index"
        " FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    row = cur.fetchone()
    if not row:
        return None
    activity_uid = row[1]
    cur.execute(
        "SELECT DISTINCT concept_code FROM activity_concept"
        " WHERE soa_id=? AND activity_id=? ORDER BY concept_code",
        (soa_id, activity_id),
    )
    concept_codes = [r[0] for r in cur.fetchall()]
    cur.execute(
        "SELECT surrogate_uid FROM activity_surrogate"
        " WHERE soa_id=? AND activity_uid=? ORDER BY surrogate_uid",
        (soa_id, activity_uid),
    )
    surrogate_uids = [r[0] for r in cur.fetchall()]
    before = {
        "id": row[0],
        "activity_uid": activity_uid,
        "name": row[2],
        "label": row[3],
        "description": row[4],
        "order_index": row[5],
        "concept_codes": concept_codes,
        "surrogate_uids": surrogate_uids,
    }

    for table in ACTIVITY_ID_TABLES:
        cur.execute(
            f"DELETE FROM {table} WHERE soa_id=? AND activity_id=?",
            (soa_id, activity_id),
        )
    _delete_activity_concepts(cur, "soa_id=? AND activity_id=?", (soa_id, activity_id))
    for table in ACTIVITY_UID_TABLES:
        cur.execute(
            f"DELETE FROM {table} WHERE soa_id=? AND activity_uid=?",
            (soa_id, activity_uid),
        )
    cur.execute("DELETE FROM activity WHERE id=? AND soa_id=?", (activity_id, soa_id))
    _record_activity_audit(
        soa_id, "delete", activity_id, before=before, after=None, cur=cur
    )
    return before
