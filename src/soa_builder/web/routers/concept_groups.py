from ..errors import REMOTE_PAYLOAD_ERRORS
import csv
import io
import json
import sqlite3
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import List, Optional

import requests
from fastapi import APIRouter, BackgroundTasks, Form, HTTPException, Request
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    StreamingResponse,
)
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from ..audit import (
    _record_activity_audit,
    _record_bc_surrogate_audit,
    _record_concept_group_audit,
)
from ..db import _connect
from ..utils import (
    CONCEPT_GROUP_UID_TABLES,
    csv_safe_row,
    get_next_concept_group_uid,
    get_next_concept_uid as _get_next_concept_uid,
    reserve_concept_group_uid,
    soa_exists,
)

router = APIRouter()
ui_router = APIRouter()
logger = logging.getLogger("soa_builder.web.routers.concept_groups")
templates = Jinja2Templates(
    directory=os.path.join(os.path.dirname(__file__), "..", "templates")
)


def _nz(v: Optional[str]) -> Optional[str]:
    """Return None for blank strings, otherwise the stripped value."""
    if v is None:
        return None
    v = v.strip()
    return v if v else None


def _next_group_uid(cur) -> str:
    """Next ConceptGroup_N from the workbench-wide counter.

    Never reissues a number, even one a deleted group had or a study
    row still uses (issue #437).
    """
    return get_next_concept_group_uid(cur)


def _group_state(cur, uid: str) -> Optional[dict]:
    """The group's fields, concept codes and member surrogates, for
    the audit trail. None when no group has this uid."""
    cur.execute(
        "SELECT name, label, description, source, withdrawn_at FROM concept_group"
        " WHERE concept_group_uid=?",
        (uid,),
    )
    row = cur.fetchone()
    if not row:
        return None
    cur.execute(
        "SELECT concept_code FROM concept_group_concept"
        " WHERE concept_group_uid=? ORDER BY concept_code",
        (uid,),
    )
    concepts = [r[0] for r in cur.fetchall()]
    cur.execute(
        "SELECT surrogate_uid FROM biomedical_concept_surrogate"
        " WHERE concept_group_uid=? ORDER BY surrogate_uid",
        (uid,),
    )
    surrogates = [r[0] for r in cur.fetchall()]
    return {
        "concept_group_uid": uid,
        "name": row[0],
        "label": row[1],
        "description": row[2],
        "source": row[3] or "custom",
        "withdrawn_at": row[4],
        "concepts": concepts,
        "surrogates": surrogates,
    }


def _audit_group_change(
    cur, action: str, group_id: int, uid: str, before: Optional[dict]
) -> None:
    """Record action in concept_group_audit if the group changed."""
    after = _group_state(cur, uid)
    if after != before:
        _record_concept_group_audit(action, group_id, uid, before, after, cur=cur)


def _group_name(cur, uid: str) -> Optional[str]:
    cur.execute("SELECT name FROM concept_group WHERE concept_group_uid=?", (uid,))
    row = cur.fetchone()
    return row[0] if row else None


def _group_id(cur, uid: str) -> Optional[int]:
    cur.execute("SELECT id FROM concept_group WHERE concept_group_uid=?", (uid,))
    row = cur.fetchone()
    return row[0] if row else None


def _group_is_used(cur, uid: str) -> bool:
    """True when a study row still refers to the group's uid."""
    for table in CONCEPT_GROUP_UID_TABLES:
        if table == "concept_group":
            continue
        cur.execute(f"SELECT 1 FROM {table} WHERE concept_group_uid=? LIMIT 1", (uid,))
        if cur.fetchone():
            return True
    return False


def _reject_withdrawn(cur, uid: str) -> None:
    """400 for a CDISC group withdrawn upstream: it stays on the
    activities that have it, but can't be assigned again (#455)."""
    cur.execute(
        "SELECT withdrawn_at FROM concept_group WHERE concept_group_uid=?", (uid,)
    )
    row = cur.fetchone()
    if row and row[0]:
        raise HTTPException(
            400,
            "This CDISC group was withdrawn upstream and can no longer be assigned.",
        )


def _activity_group_usage(
    cur, uid: str, soa_id: Optional[int] = None, activity_id: Optional[int] = None
) -> dict:
    """What the group put on each activity.

    Returns {(soa_id, activity_id): {"concept_codes": set,
    "surrogate_uids": set}}, across all studies or for one activity.
    """
    scope, params = "", [uid]
    if soa_id is not None:
        scope, params = " AND a.soa_id=? AND a.id=?", [uid, soa_id, activity_id]
    usage: dict = {}

    def _entry(key):
        return usage.setdefault(key, {"concept_codes": set(), "surrogate_uids": set()})

    cur.execute(
        "SELECT a.soa_id, a.id, ac.concept_code FROM activity_concept ac"
        " JOIN activity a ON a.id=ac.activity_id AND a.soa_id=ac.soa_id"
        f" WHERE ac.concept_group_uid=?{scope}",
        params,
    )
    for row_soa, row_activity, code in cur.fetchall():
        _entry((row_soa, row_activity))["concept_codes"].add(code)
    cur.execute(
        "SELECT a.soa_id, a.id, s.surrogate_uid FROM activity_surrogate s"
        " JOIN activity a ON a.activity_uid=s.activity_uid AND a.soa_id=s.soa_id"
        f" WHERE s.concept_group_uid=?{scope}",
        params,
    )
    for row_soa, row_activity, surrogate_uid in cur.fetchall():
        _entry((row_soa, row_activity))["surrogate_uids"].add(surrogate_uid)
    return usage


_NO_USAGE = {"concept_codes": set(), "surrogate_uids": set()}


def _group_change(uid: str, name: Optional[str], codes, surrogates, **extra) -> dict:
    """before/after for an add_ or remove_concept_group activity entry."""
    return {
        "concept_group_uid": uid,
        "name": name,
        "concept_codes": sorted(codes),
        "surrogate_uids": sorted(surrogates),
        **extra,
    }


def _add_group_to_activity(
    cur, soa_id: int, activity_id: int, activity_uid: str, uid: str
) -> int:
    """Expand the group onto the activity and audit what it added."""
    key = (soa_id, activity_id)
    before = _activity_group_usage(cur, uid, soa_id, activity_id).get(key, _NO_USAGE)
    added = _expand_group_to_activity(cur, soa_id, activity_id, activity_uid, uid)
    after = _activity_group_usage(cur, uid, soa_id, activity_id).get(key, _NO_USAGE)
    codes = after["concept_codes"] - before["concept_codes"]
    surrogates = after["surrogate_uids"] - before["surrogate_uids"]
    if codes or surrogates:
        _record_activity_audit(
            soa_id,
            "add_concept_group",
            activity_id,
            before=None,
            after=_group_change(uid, _group_name(cur, uid), codes, surrogates),
            cur=cur,
        )
    return added


def _remove_group_from_activity(
    cur, soa_id: int, activity_id: int, activity_uid: str, uid: str
) -> None:
    """Remove the group's concepts and surrogates from the activity,
    and audit what was removed."""
    from ..services.concepts import (
        _delete_activity_concepts,
        remove_concept_assignments,
    )

    usage = _activity_group_usage(cur, uid, soa_id, activity_id).get(
        (soa_id, activity_id)
    )
    # The group's codes come off the activity, so their DSS and CRF
    # assignments go too (#449).
    assignments = remove_concept_assignments(
        cur, soa_id, activity_id, usage["concept_codes"] if usage else ()
    )
    _delete_activity_concepts(
        cur,
        "activity_id=? AND soa_id=? AND concept_group_uid=?",
        (activity_id, soa_id, uid),
    )
    cur.execute(
        "DELETE FROM activity_surrogate "
        "WHERE activity_uid=? AND soa_id=? AND concept_group_uid=?",
        (activity_uid, soa_id, uid),
    )
    if usage:
        _record_activity_audit(
            soa_id,
            "remove_concept_group",
            activity_id,
            before=_group_change(
                uid,
                _group_name(cur, uid),
                usage["concept_codes"],
                usage["surrogate_uids"],
                **assignments,
            ),
            after=None,
            cur=cur,
        )


def _audit_group_delete(
    cur, group_id: int, uid: str, usage: dict, assignments: dict
) -> None:
    """Audit, in every study, what deleting the group changes.

    Call before the group's concepts, surrogates and row are deleted.
    ``usage`` is _activity_group_usage(cur, uid) taken first, and
    ``assignments`` the DSS and CRF assignments removed from each of
    those activities. One remove_concept_group entry per affected
    activity, one surrogate update per member surrogate, and the
    group's own delete entry naming the studies it changed.
    """
    state = _group_state(cur, uid)
    name = state["name"] if state else None
    for (soa_id, activity_id), entry in sorted(usage.items()):
        _record_activity_audit(
            soa_id,
            "remove_concept_group",
            activity_id,
            before=_group_change(
                uid,
                name,
                entry["concept_codes"],
                entry["surrogate_uids"],
                reason="concept group deleted",
                **assignments[(soa_id, activity_id)],
            ),
            after=None,
            cur=cur,
        )
    cur.execute(
        "SELECT id, surrogate_uid, name FROM biomedical_concept_surrogate"
        " WHERE concept_group_uid=? ORDER BY id",
        (uid,),
    )
    members = cur.fetchall()
    for surrogate_id, surrogate_uid, surrogate_name in members:
        row = {
            "id": surrogate_id,
            "surrogate_uid": surrogate_uid,
            "name": surrogate_name,
        }
        # Surrogates are global (#467): the change is to no one study.
        _record_bc_surrogate_audit(
            None,
            "update",
            surrogate_id,
            before={**row, "concept_group_uid": uid},
            after={**row, "concept_group_uid": None},
            cur=cur,
        )
    affected = sorted({soa_id for soa_id, _ in usage})
    _record_concept_group_audit(
        "delete",
        group_id,
        uid,
        before={**(state or {}), "affected_soa_ids": affected},
        after=None,
        cur=cur,
    )


def _plural(count: int, singular: str, plural: str) -> str:
    return f"{count} {singular if count == 1 else plural}"


def _assignment_counts(cur, uid: str) -> tuple:
    """How many DSS and CRF assignments deleting the group removes.

    These are the rows _delete_group takes through
    remove_concept_assignments: an assignment on an activity for a
    code the group put on that activity (#449). Counted, not deleted,
    for the delete warning (#457).
    """
    counts = []
    for table in ("activity_concept_dss", "activity_concept_crf"):
        cur.execute(
            f"SELECT COUNT(*) FROM {table} t WHERE EXISTS ("
            "SELECT 1 FROM activity_concept ac"
            " JOIN activity a ON a.id=ac.activity_id AND a.soa_id=ac.soa_id"
            " WHERE ac.concept_group_uid=? AND ac.soa_id=t.soa_id"
            " AND ac.activity_id=t.activity_id"
            " AND ac.concept_code=t.concept_code)",
            (uid,),
        )
        counts.append(cur.fetchone()[0])
    return tuple(counts)


def _delete_warning(cur, name: str, uid: str, surrogate_count: int) -> str:
    """The confirm text for deleting a group: which studies it changes."""
    usage = _activity_group_usage(cur, uid)
    soa_ids = sorted({soa_id for soa_id, _ in usage})
    if not usage and not surrogate_count:
        return f"Delete group '{name}'? No study uses it."
    if usage:
        placeholders = ",".join("?" * len(soa_ids))
        cur.execute(
            f"SELECT name FROM soa WHERE id IN ({placeholders}) ORDER BY id", soa_ids
        )
        studies = ", ".join(r[0] or "" for r in cur.fetchall())
        used = (
            f"It is used by {_plural(len(usage), 'activity', 'activities')}"
            f" in {_plural(len(soa_ids), 'study', 'studies')} ({studies})"
        )
    else:
        used = "It is not used by any activity"
    if surrogate_count:
        members = "a member" if surrogate_count == 1 else "members"
        used += (
            f" and has {_plural(surrogate_count, 'surrogate', 'surrogates')}"
            f" as {members}"
        )
    effects = []
    if usage:
        target = "that activity" if len(usage) == 1 else "those activities"
        removes = f"removes its concepts and surrogates from {target}"
        dss_count, crf_count = _assignment_counts(cur, uid)
        assignments = [
            _plural(count, f"{kind} assignment", f"{kind} assignments")
            for kind, count in (("DSS", dss_count), ("CRF", crf_count))
            if count
        ]
        if assignments:
            removes += f", along with {' and '.join(assignments)}"
            if surrogate_count:
                removes += ","
        effects.append(removes)
    if surrogate_count:
        effects.append("takes its surrogates out of the group")
    return (
        f"Delete group '{name}'? {used}. Deleting it {' and '.join(effects)}."
        " This cannot be undone."
    )


def _delete_group(cur, group_id: int, uid: str) -> None:
    """Delete a custom group and every study reference to it.

    The uid is reserved first, so it is never issued again, and every
    change is audited in the same transaction (issue #441). In every study,
    the group's activity concepts, their DSS and CRF assignments and
    the surrogates it added to activities are removed, its surrogates
    leave the group, and its grouping extensions are dropped. Nothing
    is left pointing at the uid.
    """
    from ..services.concepts import (
        _delete_activity_concepts,
        remove_concept_assignments,
    )

    reserve_concept_group_uid(cur, uid)
    usage = _activity_group_usage(cur, uid)
    # The group's codes come off each activity, so their DSS and CRF
    # assignments go too (#449).
    assignments = {
        key: remove_concept_assignments(cur, *key, entry["concept_codes"])
        for key, entry in usage.items()
    }
    _audit_group_delete(cur, group_id, uid, usage, assignments)
    cur.execute("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _delete_activity_concepts(cur, "concept_group_uid=?", (uid,))
    cur.execute("DELETE FROM activity_surrogate WHERE concept_group_uid=?", (uid,))
    cur.execute(
        "UPDATE biomedical_concept_surrogate SET concept_group_uid=NULL"
        " WHERE concept_group_uid=?",
        (uid,),
    )
    cur.execute(
        "DELETE FROM activity_grouping_extension WHERE concept_group_uid=?", (uid,)
    )
    cur.execute("DELETE FROM concept_group WHERE id=?", (group_id,))


def _fetch_group_row(cur, group_id: int, require_custom: bool = False):
    """Return (id, concept_group_uid, name, source) or raise 404/400.

    When require_custom is True, reject (400) a CDISC-sourced group —
    those are materialized from the bc-grouping service and must not
    be edited/deleted through the Custom Concept Groups admin routes
    (they'd just be overwritten by the next sync anyway).
    """
    cur.execute(
        "SELECT id, concept_group_uid, name, source FROM concept_group WHERE id=?",
        (group_id,),
    )
    row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Group not found")
    if require_custom and row[3] == "cdisc":
        raise HTTPException(
            400,
            "This group is sourced from CDISC classification data "
            "and cannot be edited or deleted here.",
        )
    return row


def _fetch_custom_group_uid(cur, group_id: int) -> str:
    """Return concept_group_uid for a group_id, rejecting CDISC-sourced
    rows (400) and unknown ids (404). For routes that mutate a group's
    definition (member concepts/surrogates) rather than assign it.
    """
    row = _fetch_group_row(cur, group_id, require_custom=True)
    return row[1]


def _expand_group_to_activity(
    cur, soa_id: int, activity_id: int, activity_uid: str, group_uid: str
) -> int:
    """Insert all group concepts into activity_concept for the given activity.

    Skips concepts already present (any source). Returns count added.
    """
    from ..services.concepts import _upsert_biomedical_concept

    cur.execute(
        "SELECT concept_code, concept_title "
        "FROM concept_group_concept WHERE concept_group_uid=?",
        (group_uid,),
    )
    concepts = cur.fetchall()
    added = 0
    for code, title in concepts:
        cur.execute(
            "SELECT 1 FROM activity_concept "
            "WHERE activity_id=? AND soa_id=? AND concept_code=?",
            (activity_id, soa_id, code),
        )
        if cur.fetchone():
            continue
        concept_uid = _get_next_concept_uid(cur, soa_id)
        cur.execute(
            "INSERT INTO activity_concept "
            "(soa_id, activity_id, activity_uid, concept_uid, "
            "concept_code, concept_title, concept_group_uid) "
            "VALUES (?,?,?,?,?,?,?)",
            (
                soa_id,
                activity_id,
                activity_uid,
                concept_uid,
                code,
                title,
                group_uid,
            ),
        )
        _upsert_biomedical_concept(cur, soa_id, concept_uid, title, code)
        added += 1

    # Also insert the group's surrogates; they are global (#467)
    cur.execute(
        "SELECT surrogate_uid FROM biomedical_concept_surrogate "
        "WHERE concept_group_uid=? ORDER BY id",
        (group_uid,),
    )
    surrogate_rows = cur.fetchall()
    for (surrogate_uid,) in surrogate_rows:
        cur.execute(
            "SELECT 1 FROM activity_surrogate "
            "WHERE soa_id=? AND activity_uid=? AND surrogate_uid=?",
            (soa_id, activity_uid, surrogate_uid),
        )
        if cur.fetchone():
            continue
        cur.execute(
            "INSERT INTO activity_surrogate "
            "(soa_id, activity_uid, surrogate_uid, concept_group_uid) "
            "VALUES (?,?,?,?)",
            (soa_id, activity_uid, surrogate_uid, group_uid),
        )
        added += 1

    return added


# ---------------------------------------------------------------------------
# Pydantic schemas (local to this router)
# ---------------------------------------------------------------------------


class ConceptGroupCreate(BaseModel):
    name: str
    label: Optional[str] = None
    description: Optional[str] = None


class ConceptGroupUpdate(BaseModel):
    name: Optional[str] = None
    label: Optional[str] = None
    description: Optional[str] = None


class ConceptsAdd(BaseModel):
    concept_codes: List[str]


class CategoryAdd(BaseModel):
    category: str


# ---------------------------------------------------------------------------
# API — list
# ---------------------------------------------------------------------------


@router.get("/concept-groups", response_class=JSONResponse, response_model=None)
def list_concept_groups():
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, concept_group_uid, name, label, description "
        "FROM concept_group WHERE source='custom' OR source IS NULL ORDER BY id"
    )
    groups = [
        {
            "id": r[0],
            "concept_group_uid": r[1],
            "name": r[2],
            "label": r[3],
            "description": r[4],
        }
        for r in cur.fetchall()
    ]
    for g in groups:
        cur.execute(
            "SELECT concept_code, concept_title "
            "FROM concept_group_concept WHERE concept_group_uid=? ORDER BY id",
            (g["concept_group_uid"],),
        )
        g["concepts"] = [{"code": r[0], "title": r[1]} for r in cur.fetchall()]
    conn.close()
    return groups


# ---------------------------------------------------------------------------
# API — create
# ---------------------------------------------------------------------------


@router.post("/concept-groups", response_class=JSONResponse, response_model=None)
def create_concept_group(payload: ConceptGroupCreate):
    name = (payload.name or "").strip()
    if not name:
        raise HTTPException(400, "Group name required")
    conn = _connect()
    cur = conn.cursor()
    uid = _next_group_uid(cur)
    cur.execute(
        "INSERT INTO concept_group "
        "(concept_group_uid, name, label, description) VALUES (?,?,?,?)",
        (uid, name, _nz(payload.label), _nz(payload.description)),
    )
    group_id = cur.lastrowid
    _audit_group_change(cur, "create", group_id, uid, None)
    conn.commit()
    conn.close()
    return {
        "id": group_id,
        "concept_group_uid": uid,
        "name": name,
        "label": _nz(payload.label),
        "description": _nz(payload.description),
    }


# ---------------------------------------------------------------------------
# API — update
# ---------------------------------------------------------------------------


@router.patch(
    "/concept-groups/{group_id}",
    response_class=JSONResponse,
    response_model=None,
)
def update_concept_group(group_id: int, payload: ConceptGroupUpdate):
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT id, concept_group_uid, name, label, description, source "
        "FROM concept_group WHERE id=?",
        (group_id,),
    )
    row = cur.fetchone()
    if not row:
        conn.close()
        raise HTTPException(404, "Group not found")
    if row[5] == "cdisc":
        conn.close()
        raise HTTPException(
            400,
            "This group is sourced from CDISC classification data "
            "and cannot be edited or deleted here.",
        )
    new_name = _nz(payload.name) if payload.name is not None else row[2]
    new_label = _nz(payload.label) if payload.label is not None else row[3]
    new_desc = _nz(payload.description) if payload.description is not None else row[4]
    before = _group_state(cur, row[1])
    cur.execute(
        "UPDATE concept_group SET name=?, label=?, description=? WHERE id=?",
        (new_name, new_label, new_desc, group_id),
    )
    _audit_group_change(cur, "update", group_id, row[1], before)
    conn.commit()
    conn.close()
    return {
        "id": row[0],
        "concept_group_uid": row[1],
        "name": new_name,
        "label": new_label,
        "description": new_desc,
    }


# ---------------------------------------------------------------------------
# API — delete
# ---------------------------------------------------------------------------


@router.delete(
    "/concept-groups/{group_id}",
    response_class=JSONResponse,
    response_model=None,
)
def delete_concept_group(group_id: int):
    conn = _connect()
    try:
        cur = conn.cursor()
        row = _fetch_group_row(cur, group_id, require_custom=True)
        _delete_group(cur, group_id, row[1])
        conn.commit()
    finally:
        # Closing without a commit rolls the delete and its audit back.
        conn.close()
    return {"deleted": True, "id": group_id}


@router.get(
    "/concept-groups/{group_id}/audit",
    response_class=JSONResponse,
    response_model=None,
)
def list_concept_group_audit(group_id: int):
    """A group's change history, newest first (issue #441).

    Still available after the group is deleted.
    """
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, concept_group_id, concept_group_uid, action,"
            " before_json, after_json, performed_at FROM concept_group_audit"
            " WHERE concept_group_id=? ORDER BY id DESC",
            (group_id,),
        )
        rows = cur.fetchall()
        if not rows:
            cur.execute("SELECT 1 FROM concept_group WHERE id=?", (group_id,))
            if not cur.fetchone():
                raise HTTPException(404, "Group not found")
    finally:
        conn.close()
    return [
        {
            "id": r[0],
            "concept_group_id": r[1],
            "concept_group_uid": r[2],
            "action": r[3],
            "before": json.loads(r[4]) if r[4] else None,
            "after": json.loads(r[5]) if r[5] else None,
            "performed_at": r[6],
        }
        for r in rows
    ]


# ---------------------------------------------------------------------------
# API — add/remove individual concepts from group definition
# ---------------------------------------------------------------------------


@router.post(
    "/concept-groups/{group_id}/concepts",
    response_class=JSONResponse,
    response_model=None,
)
def add_concepts_to_group(group_id: int, payload: ConceptsAdd):
    conn = _connect()
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    uid = row[1]
    from ..services.concepts import fetch_biomedical_concepts as _fetch_concepts

    lookup = {c["code"]: c["title"] for c in _fetch_concepts()}
    before = _group_state(cur, uid)
    added = 0
    for code in payload.concept_codes:
        code = code.strip()
        if not code:
            continue
        title = lookup.get(code, code)
        cur.execute(
            "INSERT OR IGNORE INTO concept_group_concept "
            "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
            (uid, code, title),
        )
        if cur.rowcount:
            added += 1
    _audit_group_change(cur, "add_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return {"added": added}


@router.delete(
    "/concept-groups/{group_id}/concepts/{concept_code:path}",
    response_class=JSONResponse,
    response_model=None,
)
def remove_concept_from_group(group_id: int, concept_code: str):
    conn = _connect()
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    uid = row[1]
    before = _group_state(cur, uid)
    cur.execute(
        "DELETE FROM concept_group_concept "
        "WHERE concept_group_uid=? AND concept_code=?",
        (uid, concept_code),
    )
    _audit_group_change(cur, "remove_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return {"removed": True, "concept_code": concept_code}


# ---------------------------------------------------------------------------
# API — bulk add from CDISC category
# ---------------------------------------------------------------------------


@router.post(
    "/concept-groups/{group_id}/concepts/from-category",
    response_class=JSONResponse,
    response_model=None,
)
def add_category_to_group(group_id: int, payload: CategoryAdd):
    conn = _connect()
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    uid = row[1]
    from ..services.concepts import (
        fetch_biomedical_concepts_by_category as _fetch_by_cat,
    )

    concepts = _fetch_by_cat(payload.category)
    before = _group_state(cur, uid)
    added = 0
    for c in concepts:
        cur.execute(
            "INSERT OR IGNORE INTO concept_group_concept "
            "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
            (uid, c["code"], c.get("title", c["code"])),
        )
        if cur.rowcount:
            added += 1
    _audit_group_change(cur, "add_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return {"added": added, "category": payload.category}


# ---------------------------------------------------------------------------
# API — assign / unassign group to/from activity
# ---------------------------------------------------------------------------


@router.post(
    "/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}",
    response_class=JSONResponse,
    response_model=None,
)
def assign_group_to_activity(soa_id: int, activity_id: int, group_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    act_row = cur.fetchone()
    if not act_row:
        conn.close()
        raise HTTPException(404, "Activity not found")
    activity_uid = act_row[0]

    try:
        row = _fetch_group_row(cur, group_id)
        group_uid = row[1]
        _reject_withdrawn(cur, group_uid)
        added = _add_group_to_activity(
            cur, soa_id, activity_id, activity_uid, group_uid
        )
        conn.commit()
    finally:
        conn.close()
    return {"assigned": True, "added": added, "group_uid": group_uid}


@router.delete(
    "/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}",
    response_class=JSONResponse,
    response_model=None,
)
def unassign_group_from_activity(soa_id: int, activity_id: int, group_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        row = _fetch_group_row(cur, group_id)
        group_uid = row[1]
        cur.execute(
            "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
            (activity_id, soa_id),
        )
        act_row = cur.fetchone()
        if not act_row:
            raise HTTPException(404, "Activity not found")
        # Same as the UI: the group's surrogates go too.
        _remove_group_from_activity(cur, soa_id, activity_id, act_row[0], group_uid)
        conn.commit()
    finally:
        conn.close()
    return {"unassigned": True, "group_uid": group_uid}


# ---------------------------------------------------------------------------
# UI — concept group management page
# ---------------------------------------------------------------------------


def _custom_groups_with_members(cur) -> list:
    """Custom groups in id order, each with its members.

    ``concepts`` are sorted by title and ``surrogates`` by name, as
    the Custom Concept Groups page and its CSV export show them.
    Surrogates are global (#467); each lists the names of the studies
    that assign it (``used_in_soas``).
    """
    cur.execute(
        "SELECT id, concept_group_uid, name, label, description "
        "FROM concept_group WHERE source='custom' OR source IS NULL ORDER BY id"
    )
    groups = [
        {
            "id": r[0],
            "concept_group_uid": r[1],
            "name": r[2],
            "label": r[3],
            "description": r[4],
        }
        for r in cur.fetchall()
    ]
    for g in groups:
        # Concepts sorted alphabetically by title
        cur.execute(
            "SELECT concept_code, concept_title "
            "FROM concept_group_concept WHERE concept_group_uid=? "
            "ORDER BY concept_title COLLATE NOCASE ASC",
            (g["concept_group_uid"],),
        )
        g["concepts"] = [{"code": r[0], "title": r[1]} for r in cur.fetchall()]
        # The group's member surrogates
        cur.execute(
            "SELECT id, surrogate_uid, name, label "
            "FROM biomedical_concept_surrogate "
            "WHERE concept_group_uid=? "
            "ORDER BY name COLLATE NOCASE, id",
            (g["concept_group_uid"],),
        )
        g["surrogates"] = [
            {"id": r[0], "surrogate_uid": r[1], "name": r[2], "label": r[3]}
            for r in cur.fetchall()
        ]
        for surrogate in g["surrogates"]:
            surrogate["used_in_soas"] = _studies_using_surrogate(
                cur, surrogate["surrogate_uid"]
            )
    return groups


def _studies_using_surrogate(cur, surrogate_uid: str) -> list:
    """Names of the studies that assign the surrogate to an activity."""
    cur.execute(
        "SELECT DISTINCT s.name FROM activity_surrogate asr"
        " JOIN soa s ON s.id=asr.soa_id WHERE asr.surrogate_uid=?",
        (surrogate_uid,),
    )
    return sorted((r[0] or "" for r in cur.fetchall()), key=str.casefold)


_EXPORT_FIELDS = [
    "group_uid",
    "group_name",
    "group_label",
    "group_description",
    "member_type",
    "member_code",
    "member_name",
    "member_label",
    "used_in_soas",
]


def _custom_groups_csv_rows(groups: list) -> list:
    """One row per (group, member), groups by name.

    A group with no members still gets one row with the member
    columns blank, so the curation team sees every group.
    """
    rows = []
    for g in sorted(groups, key=lambda grp: (grp["name"].casefold(), grp["id"])):
        group_cols = {
            "group_uid": g["concept_group_uid"],
            "group_name": g["name"],
            "group_label": g["label"] or "",
            "group_description": g["description"] or "",
        }
        members = [
            {
                "member_type": "BC",
                "member_code": c["code"],
                "member_name": c["title"] or "",
                "member_label": "",
                "used_in_soas": "",
            }
            for c in g["concepts"]
        ] + [
            {
                "member_type": "Surrogate",
                "member_code": s["surrogate_uid"],
                "member_name": s["name"],
                "member_label": s["label"] or "",
                "used_in_soas": "; ".join(s["used_in_soas"]),
            }
            for s in g["surrogates"]
        ]
        if not members:
            members = [dict.fromkeys(_EXPORT_FIELDS[4:], "")]
        rows.extend({**group_cols, **m} for m in members)
    return rows


@ui_router.get("/ui/concept-groups/export/csv")
def ui_export_custom_concept_groups_csv():
    """Download custom groups and their members as CSV (#453)."""
    conn = _connect()
    try:
        groups = _custom_groups_with_members(conn.cursor())
    finally:
        conn.close()
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=_EXPORT_FIELDS)
    writer.writeheader()
    # Names and descriptions are free text (#476).
    writer.writerows(csv_safe_row(row) for row in _custom_groups_csv_rows(groups))
    return StreamingResponse(
        io.BytesIO(out.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers={
            "Content-Disposition": 'attachment; filename="custom_concept_groups.csv"'
        },
    )


@ui_router.get("/ui/concept-groups", response_class=HTMLResponse)
def ui_list_concept_groups(request: Request):
    conn = _connect()
    cur = conn.cursor()
    groups = _custom_groups_with_members(cur)
    for g in groups:
        g["delete_warning"] = _delete_warning(
            cur, g["name"], g["concept_group_uid"], len(g["surrogates"])
        )

    # Surrogates not yet in any group, for the add dropdown
    cur.execute(
        "SELECT id, surrogate_uid, name, label "
        "FROM biomedical_concept_surrogate "
        "WHERE concept_group_uid IS NULL "
        "ORDER BY name COLLATE NOCASE, id"
    )
    all_unassigned_surrogates = [
        {"id": r[0], "surrogate_uid": r[1], "name": r[2], "label": r[3]}
        for r in cur.fetchall()
    ]
    conn.close()
    from ..services.concepts import (
        fetch_biomedical_concept_categories as _fetch_cats,
        fetch_biomedical_concepts as _fetch_concepts,
    )

    return templates.TemplateResponse(
        request,
        "concept_groups.html",
        {
            "request": request,
            "groups": groups,
            "concepts": _fetch_concepts(),
            "categories": _fetch_cats(),
            "all_unassigned_surrogates": all_unassigned_surrogates,
        },
    )


# ---------------------------------------------------------------------------
# UI — create / update / delete (form POST → redirect to list)
# ---------------------------------------------------------------------------


@ui_router.post("/ui/concept-groups/create", response_class=HTMLResponse)
def ui_create_concept_group(
    request: Request,
    name: str = Form(...),
    label: str = Form(""),
    description: str = Form(""),
    copy_from_group_id: str = Form(""),
):
    name = name.strip()
    if not name:
        raise HTTPException(400, "Group name required")
    conn = _connect()
    cur = conn.cursor()
    uid = _next_group_uid(cur)
    cur.execute(
        "INSERT INTO concept_group "
        "(concept_group_uid, name, label, description) VALUES (?,?,?,?)",
        (uid, name, _nz(label), _nz(description)),
    )
    new_group_id = cur.lastrowid
    # Copy concepts from an existing group if requested
    copy_id = int(copy_from_group_id) if copy_from_group_id.strip() else None
    if copy_id:
        cur.execute(
            "SELECT concept_group_uid FROM concept_group WHERE id=?", (copy_id,)
        )
        src_row = cur.fetchone()
        if src_row:
            cur.execute(
                "INSERT OR IGNORE INTO concept_group_concept "
                "(concept_group_uid, concept_code, concept_title) "
                "SELECT ?, concept_code, concept_title "
                "FROM concept_group_concept WHERE concept_group_uid=?",
                (uid, src_row[0]),
            )
    _audit_group_change(cur, "create", new_group_id, uid, None)
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


@ui_router.post("/ui/concept-groups/{group_id}/update", response_class=HTMLResponse)
def ui_update_concept_group(
    request: Request,
    group_id: int,
    name: str = Form(...),
    label: str = Form(""),
    description: str = Form(""),
):
    conn = _connect()
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    new_name = name.strip() or row[2]
    before = _group_state(cur, row[1])
    cur.execute(
        "UPDATE concept_group SET name=?, label=?, description=? WHERE id=?",
        (new_name, _nz(label), _nz(description), group_id),
    )
    _audit_group_change(cur, "update", group_id, row[1], before)
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


@ui_router.post("/ui/concept-groups/{group_id}/delete", response_class=HTMLResponse)
def ui_delete_concept_group(request: Request, group_id: int):
    conn = _connect()
    try:
        cur = conn.cursor()
        row = _fetch_group_row(cur, group_id, require_custom=True)
        _delete_group(cur, group_id, row[1])
        conn.commit()
    finally:
        # Closing without a commit rolls the delete and its audit back.
        conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


# ---------------------------------------------------------------------------
# UI — add/remove concept from group definition
# ---------------------------------------------------------------------------


@ui_router.post(
    "/ui/concept-groups/{group_id}/concepts/add", response_class=HTMLResponse
)
def ui_add_concept_to_group(
    request: Request,
    group_id: int,
    concept_code: str = Form(...),
):
    code = concept_code.strip()
    if not code:
        raise HTTPException(400, "concept_code required")
    conn = _connect()
    cur = conn.cursor()
    uid = _fetch_custom_group_uid(cur, group_id)
    from ..services.concepts import fetch_biomedical_concepts as _fetch_concepts

    lookup = {c["code"]: c["title"] for c in _fetch_concepts()}
    title = lookup.get(code, code)
    before = _group_state(cur, uid)
    cur.execute(
        "INSERT OR IGNORE INTO concept_group_concept "
        "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
        (uid, code, title),
    )
    _audit_group_change(cur, "add_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


@ui_router.post(
    "/ui/concept-groups/{group_id}/concepts/remove",
    response_class=HTMLResponse,
)
def ui_remove_concept_from_group(
    request: Request,
    group_id: int,
    concept_code: str = Form(...),
):
    conn = _connect()
    cur = conn.cursor()
    uid = _fetch_custom_group_uid(cur, group_id)
    before = _group_state(cur, uid)
    cur.execute(
        "DELETE FROM concept_group_concept "
        "WHERE concept_group_uid=? AND concept_code=?",
        (uid, concept_code.strip()),
    )
    _audit_group_change(cur, "remove_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


@ui_router.post(
    "/ui/concept-groups/{group_id}/concepts/add-category",
    response_class=HTMLResponse,
)
def ui_add_category_to_group(
    request: Request,
    group_id: int,
    category: str = Form(...),
):
    conn = _connect()
    cur = conn.cursor()
    uid = _fetch_custom_group_uid(cur, group_id)
    from ..services.concepts import (
        fetch_biomedical_concepts_by_category as _fetch_by_cat,
    )

    concepts = _fetch_by_cat(category.strip())
    before = _group_state(cur, uid)
    for c in concepts:
        cur.execute(
            "INSERT OR IGNORE INTO concept_group_concept "
            "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
            (uid, c["code"], c.get("title", c["code"])),
        )
    _audit_group_change(cur, "add_concepts", group_id, uid, before)
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


# ---------------------------------------------------------------------------
# UI — add/remove surrogate from group definition
# ---------------------------------------------------------------------------


@ui_router.post(
    "/ui/concept-groups/{group_id}/surrogates/add", response_class=HTMLResponse
)
def ui_add_surrogate_to_group(
    request: Request,
    group_id: int,
    surrogate_id: int = Form(...),
):
    conn = _connect()
    try:
        cur = conn.cursor()
        group_uid = _fetch_custom_group_uid(cur, group_id)
        _set_surrogate_group(
            cur, group_id, group_uid, surrogate_id, group_uid, "add_surrogate"
        )
        conn.commit()
    finally:
        conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


def _set_surrogate_group(
    cur,
    group_id: int,
    group_uid: str,
    surrogate_id: int,
    new_uid: Optional[str],
    action: str,
) -> None:
    """Move a surrogate into (new_uid) or out of (None) group_uid,
    and audit it in the group and in the surrogate's own audit
    (no soa_id: surrogates are global, #467).

    Removing only applies to a surrogate in this group; a surrogate
    that is not changes nothing.
    """
    cur.execute(
        "SELECT surrogate_uid, name, concept_group_uid"
        " FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate_id,),
    )
    row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Surrogate not found")
    surrogate_uid, surrogate_name, old_uid = row
    if old_uid == new_uid or (new_uid is None and old_uid != group_uid):
        return
    before_group = _group_state(cur, group_uid)
    cur.execute(
        "UPDATE biomedical_concept_surrogate SET concept_group_uid=? WHERE id=?",
        (new_uid, surrogate_id),
    )
    surrogate = {
        "id": surrogate_id,
        "surrogate_uid": surrogate_uid,
        "name": surrogate_name,
    }
    _record_bc_surrogate_audit(
        None,
        "update",
        surrogate_id,
        before={**surrogate, "concept_group_uid": old_uid},
        after={**surrogate, "concept_group_uid": new_uid},
        cur=cur,
    )
    _audit_group_change(cur, action, group_id, group_uid, before_group)


@ui_router.post(
    "/ui/concept-groups/{group_id}/surrogates/remove",
    response_class=HTMLResponse,
)
def ui_remove_surrogate_from_group(
    request: Request,
    group_id: int,
    surrogate_id: int = Form(...),
):
    conn = _connect()
    try:
        cur = conn.cursor()
        group_uid = _fetch_custom_group_uid(cur, group_id)
        _set_surrogate_group(
            cur, group_id, group_uid, surrogate_id, None, "remove_surrogate"
        )
        conn.commit()
    finally:
        conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


# ---------------------------------------------------------------------------
# UI — HTMX add/remove group on activity (returns concepts_cell partial)
# ---------------------------------------------------------------------------


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/add",
    response_class=HTMLResponse,
)
def ui_add_group_to_activity(
    request: Request,
    background_tasks: BackgroundTasks,
    soa_id: int,
    activity_id: int,
    concept_group_uid: str = Form(...),
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    act_row = cur.fetchone()
    if not act_row:
        conn.close()
        raise HTTPException(404, "Activity not found")
    activity_uid = act_row[0]

    cur.execute(
        "SELECT 1 FROM concept_group WHERE concept_group_uid=?",
        (concept_group_uid,),
    )
    if not cur.fetchone():
        conn.close()
        raise HTTPException(404, "Group not found")
    try:
        _reject_withdrawn(cur, concept_group_uid)
    except HTTPException:
        conn.close()
        raise

    # Fetch group concepts before expanding (for background enrichment)
    cur.execute(
        "SELECT concept_code FROM concept_group_concept WHERE concept_group_uid=?",
        (concept_group_uid,),
    )
    codes = [r[0] for r in cur.fetchall()]

    _add_group_to_activity(cur, soa_id, activity_id, activity_uid, concept_group_uid)
    conn.commit()
    conn.close()

    from ..services.concepts import (
        _enrich_biomedical_concept_bg,
        _enrich_code_bg,
        _populate_biomedical_concept_properties_bg,
    )

    for code in codes:
        background_tasks.add_task(_enrich_biomedical_concept_bg, code, soa_id)
        background_tasks.add_task(_enrich_code_bg, code, soa_id)
        background_tasks.add_task(
            _populate_biomedical_concept_properties_bg,
            code,
            None,
            soa_id,
        )

    from .bc_surrogates import _render_concepts_cell

    return _render_concepts_cell(request, soa_id, activity_id)


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/remove",
    response_class=HTMLResponse,
)
def ui_remove_group_from_activity(
    request: Request,
    soa_id: int,
    activity_id: int,
    concept_group_uid: str = Form(...),
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    act_row = cur.fetchone()
    if not act_row:
        conn.close()
        raise HTTPException(404, "Activity not found")
    activity_uid = act_row[0]
    _remove_group_from_activity(
        cur, soa_id, activity_id, activity_uid, concept_group_uid
    )
    conn.commit()
    conn.close()

    from .bc_surrogates import _render_concepts_cell

    return _render_concepts_cell(request, soa_id, activity_id)


# ---------------------------------------------------------------------------
# BC Grouping Explorer — proxy to the cdisc-biomedical-concept-groupings
# service. This section is independent of the Custom Concept Groups
# code above: it makes no changes to ui_list_concept_groups and adds
# no data to its response.
# ---------------------------------------------------------------------------

_BC_GROUPING_SERVICE_URL = os.environ.get(
    "BC_GROUPING_SERVICE_URL", "http://127.0.0.1:8901"
)
_BC_GROUPING_REQUEST_TIMEOUT = float(os.environ.get("BC_GROUPING_REQUEST_TIMEOUT", "3"))
_BC_GROUPING_CACHE_TTL = int(os.environ.get("BC_GROUPING_CACHE_TTL", "300"))
_BC_GROUPING_PAGE_LIMIT = 500

_bc_grouping_cache = {"data": None, "fetched_at": 0}


def _bc_grouping_fetch_all(path: str, limit: int = _BC_GROUPING_PAGE_LIMIT) -> list:
    """GET every page of a paginated bc-grouping-service list endpoint."""
    items = []
    offset = 0
    while True:
        resp = requests.get(
            f"{_BC_GROUPING_SERVICE_URL}{path}",
            params={"limit": limit, "offset": offset},
            timeout=_BC_GROUPING_REQUEST_TIMEOUT,
        )
        resp.raise_for_status()
        page = resp.json()
        items.extend(page.get("items", []))
        offset += limit
        if offset >= page.get("total", 0):
            break
    return items


def fetch_bc_grouping_data(force: bool = False) -> dict:
    """Fetch (and cache) BC/scheme/value/assignment data from the
    bc-grouping service. Never raises — on any failure, returns
    available=False with a human-readable detail message.
    """
    now = time.time()
    if (
        not force
        and _bc_grouping_cache.get("data")
        and now - _bc_grouping_cache.get("fetched_at", 0) < _BC_GROUPING_CACHE_TTL
    ):
        return _bc_grouping_cache["data"]

    try:
        data = {
            "bcs": _bc_grouping_fetch_all("/biomedical-concepts"),
            "schemes": _bc_grouping_fetch_all("/classification-schemes"),
            "values": _bc_grouping_fetch_all("/classification-values"),
            "assignments": _bc_grouping_fetch_all("/classification-assignments"),
        }
        result = {"available": True, "detail": "", "data": data}
    except requests.exceptions.Timeout:
        result = {
            "available": False,
            "detail": (
                "BC Grouping service timed out. It may be slow to start "
                "or temporarily unavailable."
            ),
            "data": None,
        }
    except requests.exceptions.ConnectionError:
        result = {
            "available": False,
            "detail": (
                "BC Grouping service is not reachable at "
                f"{_BC_GROUPING_SERVICE_URL}. Make sure it is running "
                "(python run.py in cdisc-biomedical-concept-groupings)."
            ),
            "data": None,
        }
    except REMOTE_PAYLOAD_ERRORS as exc:
        logger.warning("BC Grouping service fetch failed: %s", exc)
        result = {
            "available": False,
            "detail": "BC Grouping service request failed. See server logs.",
            "data": None,
        }

    if result["available"]:
        _bc_grouping_cache["data"] = result
        _bc_grouping_cache["fetched_at"] = now
    return result


_NCIT_CODE_RE = re.compile(r"^C\d+$")


def sync_cdisc_concept_groups(force: bool = False) -> dict:
    """Materialize CDISC classification values as `concept_group` /
    `concept_group_concept` rows tagged source='cdisc', so the whole
    existing group add/remove/display pipeline works for them
    unchanged. Full idempotent replace-sync scoped strictly to
    source='cdisc' rows — never touches source='custom' rows.

    Never raises. If the bc-grouping service is unavailable, logs a
    warning and returns without touching the database — previously
    synced groups must keep working through a transient outage.
    """
    result = fetch_bc_grouping_data(force=force)
    if not result["available"]:
        logger.warning(
            "sync_cdisc_concept_groups: service unavailable (%s), skipping sync",
            result["detail"],
        )
        return {"synced": False, "detail": result["detail"]}

    data = result["data"]
    bcs_by_id = {bc["bc_id"]: bc for bc in data["bcs"]}
    schemes_by_id = {s["scheme_id"]: s for s in data["schemes"]}
    assignments_by_value = {}
    for a in data["assignments"]:
        assignments_by_value.setdefault(a["value_id"], []).append(a)

    conn = _connect()
    cur = conn.cursor()
    try:
        current_uids = set()
        groups_synced = 0
        members_synced = 0
        removed = withdrawn = restored = 0

        for value in data["values"]:
            scheme = schemes_by_id.get(value["scheme_id"])
            if not scheme:
                continue
            uid = f"cdisc:{value['scheme_id']}:{value['value_id']}"
            current_uids.add(uid)
            # Each change is audited in concept_group_audit (#455): a
            # new group as one create entry, an existing one step by
            # step. _audit_group_change writes nothing when a step
            # changed nothing.
            before = _group_state(cur, uid)
            group_id = _group_id(cur, uid)
            if before and before["withdrawn_at"]:
                cur.execute(
                    "UPDATE concept_group SET withdrawn_at=NULL"
                    " WHERE concept_group_uid=?",
                    (uid,),
                )
                _audit_group_change(cur, "restore", group_id, uid, before)
                restored += 1
            step = _group_state(cur, uid)
            cur.execute(
                """INSERT INTO concept_group
                    (concept_group_uid, name, label, description, source,
                     cdisc_scheme_id, cdisc_scheme_name, cdisc_value_id)
                VALUES (?,?,?,?,'cdisc',?,?,?)
                ON CONFLICT(concept_group_uid) DO UPDATE SET
                    name=excluded.name,
                    description=excluded.description,
                    source='cdisc',
                    cdisc_scheme_id=excluded.cdisc_scheme_id,
                    cdisc_scheme_name=excluded.cdisc_scheme_name,
                    cdisc_value_id=excluded.cdisc_value_id""",
                (
                    uid,
                    value["label"],
                    None,
                    value.get("description"),
                    value["scheme_id"],
                    scheme["name"],
                    value["value_id"],
                ),
            )
            groups_synced += 1
            if before:
                _audit_group_change(cur, "update", group_id, uid, step)
                step = _group_state(cur, uid)

            desired_codes = set()
            for a in assignments_by_value.get(value["value_id"], []):
                bc = bcs_by_id.get(a["bc_id"])
                if not bc:
                    continue
                ncit_code = bc.get("ncit_code") or ""
                code = ncit_code if _NCIT_CODE_RE.match(ncit_code) else bc["bc_id"]
                desired_codes.add(code)
                cur.execute(
                    """INSERT INTO concept_group_concept
                        (concept_group_uid, concept_code, concept_title)
                    VALUES (?,?,?)
                    ON CONFLICT(concept_group_uid, concept_code) DO UPDATE SET
                        concept_title=excluded.concept_title""",
                    (uid, code, bc["short_name"]),
                )
                members_synced += 1
            if before:
                _audit_group_change(cur, "add_concepts", group_id, uid, step)
                step = _group_state(cur, uid)

            # Remove members no longer assigned to this value.
            if desired_codes:
                placeholders = ",".join("?" for _ in desired_codes)
                cur.execute(
                    "DELETE FROM concept_group_concept "
                    f"WHERE concept_group_uid=? AND concept_code NOT IN ({placeholders})",
                    (uid, *desired_codes),
                )
            else:
                cur.execute(
                    "DELETE FROM concept_group_concept WHERE concept_group_uid=?",
                    (uid,),
                )
            if before:
                _audit_group_change(cur, "remove_concepts", group_id, uid, step)
            else:
                _record_concept_group_audit(
                    "create",
                    _group_id(cur, uid),
                    uid,
                    None,
                    _group_state(cur, uid),
                    cur=cur,
                )

        # CDISC-sourced groups no longer present upstream: deleted when
        # no study uses them, otherwise kept and marked withdrawn, so
        # study data never changes without someone acting (#455).
        cur.execute("SELECT concept_group_uid FROM concept_group WHERE source='cdisc'")
        existing_cdisc_uids = {r[0] for r in cur.fetchall()}
        stale_uids = existing_cdisc_uids - current_uids
        if not current_uids and stale_uids:
            # An empty upstream is far likelier a broken service than
            # every classification value retired at once.
            logger.warning(
                "sync_cdisc_concept_groups: upstream returned no groups;"
                " keeping %d existing CDISC groups",
                len(stale_uids),
            )
            stale_uids = set()
        now = datetime.now(timezone.utc).isoformat()
        for uid in sorted(stale_uids):
            state = _group_state(cur, uid)
            group_id = _group_id(cur, uid)
            if _group_is_used(cur, uid):
                if not state["withdrawn_at"]:
                    cur.execute(
                        "UPDATE concept_group SET withdrawn_at=?"
                        " WHERE concept_group_uid=?",
                        (now, uid),
                    )
                    _audit_group_change(cur, "withdraw", group_id, uid, state)
                    withdrawn += 1
                continue
            cur.execute(
                "DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,)
            )
            cur.execute(
                "DELETE FROM concept_group WHERE concept_group_uid=? AND source='cdisc'",
                (uid,),
            )
            _record_concept_group_audit(
                "delete",
                group_id,
                uid,
                before={**state, "reason": "removed upstream"},
                after=None,
                cur=cur,
            )
            removed += 1

        conn.commit()
        summary = {
            "synced": True,
            "groups": groups_synced,
            "members": members_synced,
            "removed": removed,
            "withdrawn": withdrawn,
            "restored": restored,
        }
        logger.info("sync_cdisc_concept_groups: %s", summary)
        return summary
    except (KeyError, TypeError, ValueError, sqlite3.Error) as exc:
        conn.rollback()
        logger.warning("sync_cdisc_concept_groups failed: %s", exc)
        return {"synced": False, "detail": str(exc)}
    finally:
        conn.close()


@ui_router.get("/ui/concept-groups/bc-status", response_class=HTMLResponse)
def ui_bc_grouping_status(request: Request):
    """Return HTML partial indicating BC Grouping service availability."""
    try:
        resp = requests.get(
            f"{_BC_GROUPING_SERVICE_URL}/health",
            timeout=_BC_GROUPING_REQUEST_TIMEOUT,
        )
        if resp.status_code < 500:
            status, detail = "ok", "BC Grouping service is connected."
        else:
            status = "error"
            detail = f"BC Grouping service returned HTTP {resp.status_code}."
    except requests.exceptions.Timeout:
        status, detail = (
            "error",
            "BC Grouping service timed out. It may be temporarily unavailable.",
        )
    except requests.exceptions.ConnectionError:
        status, detail = (
            "error",
            (f"BC Grouping service is not reachable at {_BC_GROUPING_SERVICE_URL}."),
        )
    except requests.RequestException as exc:
        logger.warning("BC Grouping service health check failed: %s", exc)
        status, detail = (
            "error",
            "BC Grouping service check failed. See server logs.",
        )

    return templates.TemplateResponse(
        request,
        "bc_status.html",
        {"status": status, "detail": detail},
    )


@ui_router.get("/ui/concept-groups/bc-explorer", response_class=HTMLResponse)
def ui_bc_explorer(request: Request):
    """Return the BC Grouping Explorer partial (or an unavailable card)."""
    result = fetch_bc_grouping_data()
    return templates.TemplateResponse(
        request,
        "bc_explorer.html",
        {
            "available": result["available"],
            "detail": result["detail"],
            "data": result["data"],
        },
    )


@ui_router.post("/ui/concept-groups/bc-explorer/refresh", response_class=HTMLResponse)
def ui_bc_explorer_refresh(request: Request):
    """Force refresh of the BC Grouping cache and redirect back to the list."""
    fetch_bc_grouping_data(force=True)
    sync_cdisc_concept_groups(force=True)
    if request.headers.get("HX-Request") == "true":
        return HTMLResponse("", headers={"HX-Redirect": "/ui/concept-groups"})
    return HTMLResponse("<script>window.location='/ui/concept-groups';</script>")
