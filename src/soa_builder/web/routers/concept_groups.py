from ..errors import REMOTE_PAYLOAD_ERRORS
import sqlite3
import logging
import os
import re
import time
from typing import List, Optional

import requests
from fastapi import APIRouter, BackgroundTasks, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from ..db import _connect
from ..utils import (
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


def _delete_group(cur, group_id: int, uid: str) -> None:
    """Delete a custom group and every study reference to it.

    The uid is reserved first, so it is never issued again. In every
    study, the group's activity concepts and the surrogates it added
    to activities are removed, its surrogates leave the group, and its
    grouping extensions are dropped. Nothing is left pointing at the
    uid.
    """
    from ..services.concepts import _delete_activity_concepts

    reserve_concept_group_uid(cur, uid)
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

    # Also insert surrogates that belong to this group
    cur.execute(
        "SELECT surrogate_uid FROM biomedical_concept_surrogate "
        "WHERE concept_group_uid=? AND soa_id=?",
        (group_uid, soa_id),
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
    cur.execute(
        "UPDATE concept_group SET name=?, label=?, description=? WHERE id=?",
        (new_name, new_label, new_desc, group_id),
    )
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
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    _delete_group(cur, group_id, row[1])
    conn.commit()
    conn.close()
    return {"deleted": True, "id": group_id}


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
    cur.execute(
        "DELETE FROM concept_group_concept "
        "WHERE concept_group_uid=? AND concept_code=?",
        (uid, concept_code),
    )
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
    added = 0
    for c in concepts:
        cur.execute(
            "INSERT OR IGNORE INTO concept_group_concept "
            "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
            (uid, c["code"], c.get("title", c["code"])),
        )
        if cur.rowcount:
            added += 1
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

    row = _fetch_group_row(cur, group_id)
    group_uid = row[1]

    added = _expand_group_to_activity(cur, soa_id, activity_id, activity_uid, group_uid)
    conn.commit()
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
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id)
    group_uid = row[1]
    from ..services.concepts import _delete_activity_concepts

    _delete_activity_concepts(
        cur,
        "activity_id=? AND soa_id=? AND concept_group_uid=?",
        (activity_id, soa_id, group_uid),
    )
    conn.commit()
    conn.close()
    return {"unassigned": True, "group_uid": group_uid}


# ---------------------------------------------------------------------------
# UI — concept group management page
# ---------------------------------------------------------------------------


@ui_router.get("/ui/concept-groups", response_class=HTMLResponse)
def ui_list_concept_groups(request: Request):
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
        # Concepts sorted alphabetically by title
        cur.execute(
            "SELECT concept_code, concept_title "
            "FROM concept_group_concept WHERE concept_group_uid=? "
            "ORDER BY concept_title COLLATE NOCASE ASC",
            (g["concept_group_uid"],),
        )
        g["concepts"] = [{"code": r[0], "title": r[1]} for r in cur.fetchall()]
        # Surrogates assigned to this group (from all SOAs)
        cur.execute(
            "SELECT bcs.id, bcs.soa_id, bcs.surrogate_uid, bcs.name, bcs.label, "
            "s.name AS soa_name "
            "FROM biomedical_concept_surrogate bcs "
            "JOIN soa s ON s.id=bcs.soa_id "
            "WHERE bcs.concept_group_uid=? "
            "ORDER BY bcs.soa_id, bcs.name COLLATE NOCASE",
            (g["concept_group_uid"],),
        )
        g["surrogates"] = [
            {
                "id": r[0],
                "soa_id": r[1],
                "surrogate_uid": r[2],
                "name": r[3],
                "label": r[4],
                "soa_name": r[5],
            }
            for r in cur.fetchall()
        ]

    # All surrogates (all SOAs) not yet assigned to any group, for add dropdown
    cur.execute(
        "SELECT bcs.id, bcs.soa_id, bcs.surrogate_uid, bcs.name, bcs.label, "
        "s.name AS soa_name "
        "FROM biomedical_concept_surrogate bcs "
        "JOIN soa s ON s.id=bcs.soa_id "
        "WHERE bcs.concept_group_uid IS NULL "
        "ORDER BY s.name COLLATE NOCASE, bcs.name COLLATE NOCASE"
    )
    all_unassigned_surrogates = [
        {
            "id": r[0],
            "soa_id": r[1],
            "surrogate_uid": r[2],
            "name": r[3],
            "label": r[4],
            "soa_name": r[5],
        }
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
    cur.execute(
        "UPDATE concept_group SET name=?, label=?, description=? WHERE id=?",
        (new_name, _nz(label), _nz(description), group_id),
    )
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


@ui_router.post("/ui/concept-groups/{group_id}/delete", response_class=HTMLResponse)
def ui_delete_concept_group(request: Request, group_id: int):
    conn = _connect()
    cur = conn.cursor()
    row = _fetch_group_row(cur, group_id, require_custom=True)
    _delete_group(cur, group_id, row[1])
    conn.commit()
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
    cur.execute(
        "INSERT OR IGNORE INTO concept_group_concept "
        "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
        (uid, code, title),
    )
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
    cur.execute(
        "DELETE FROM concept_group_concept "
        "WHERE concept_group_uid=? AND concept_code=?",
        (uid, concept_code.strip()),
    )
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
    for c in concepts:
        cur.execute(
            "INSERT OR IGNORE INTO concept_group_concept "
            "(concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
            (uid, c["code"], c.get("title", c["code"])),
        )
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
    cur = conn.cursor()
    group_uid = _fetch_custom_group_uid(cur, group_id)
    cur.execute(
        "UPDATE biomedical_concept_surrogate SET concept_group_uid=? WHERE id=?",
        (group_uid, surrogate_id),
    )
    conn.commit()
    conn.close()
    return RedirectResponse("/ui/concept-groups", status_code=303)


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
    cur = conn.cursor()
    cur.execute(
        "UPDATE biomedical_concept_surrogate SET concept_group_uid=NULL WHERE id=?",
        (surrogate_id,),
    )
    conn.commit()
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

    # Fetch group concepts before expanding (for background enrichment)
    cur.execute(
        "SELECT concept_code FROM concept_group_concept WHERE concept_group_uid=?",
        (concept_group_uid,),
    )
    codes = [r[0] for r in cur.fetchall()]

    _expand_group_to_activity(cur, soa_id, activity_id, activity_uid, concept_group_uid)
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
    from ..services.concepts import _delete_activity_concepts

    _delete_activity_concepts(
        cur,
        "activity_id=? AND soa_id=? AND concept_group_uid=?",
        (activity_id, soa_id, concept_group_uid),
    )
    cur.execute(
        "DELETE FROM activity_surrogate "
        "WHERE activity_uid=? AND soa_id=? AND concept_group_uid=?",
        (activity_uid, soa_id, concept_group_uid),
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

        for value in data["values"]:
            scheme = schemes_by_id.get(value["scheme_id"])
            if not scheme:
                continue
            uid = f"cdisc:{value['scheme_id']}:{value['value_id']}"
            current_uids.add(uid)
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

        # Remove CDISC-sourced groups no longer present upstream.
        cur.execute("SELECT concept_group_uid FROM concept_group WHERE source='cdisc'")
        existing_cdisc_uids = {r[0] for r in cur.fetchall()}
        stale_uids = existing_cdisc_uids - current_uids
        for uid in stale_uids:
            cur.execute(
                "DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,)
            )
            cur.execute(
                "DELETE FROM concept_group WHERE concept_group_uid=? AND source='cdisc'",
                (uid,),
            )

        conn.commit()
        summary = {
            "synced": True,
            "groups": groups_synced,
            "members": members_synced,
            "removed": len(stale_uids),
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
