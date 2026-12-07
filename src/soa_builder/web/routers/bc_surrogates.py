"""BC Surrogates: named placeholders for concepts not yet in the CDISC
Library.

A surrogate is a workbench-wide definition shared by every study,
like a custom concept group (issue #467): biomedical_concept_surrogate
has no soa_id and uids (BiomedicalConceptSurrogate_N) are numbered
across the workbench. Assigning a surrogate to an activity
(activity_surrogate) is per study. A change to a definition is
audited with no soa_id; what it does to a study's activities is
audited in that study's activity_audit.
"""

import csv
import io
import logging
import os
from typing import Optional

from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    StreamingResponse,
)
from fastapi.templating import Jinja2Templates

from ..audit import _record_activity_audit, _record_bc_surrogate_audit
from ..db import _connect
from ..schemas import BCSurrogateCreate, BCSurrogateUpdate
from ..utils import csv_safe_row, get_next_bc_surrogate_uid, soa_exists

router = APIRouter()
ui_router = APIRouter()
logger = logging.getLogger("soa_builder.web.routers.bc_surrogates")
templates = Jinja2Templates(
    directory=os.path.join(os.path.dirname(__file__), "..", "templates")
)

_FIELDS = ("id", "surrogate_uid", "name", "label", "description", "reference")
_SELECT_FIELDS = ", ".join(f"bcs.{f}" for f in _FIELDS)


def _nz(v: Optional[str]) -> Optional[str]:
    """Return None for blank strings, otherwise the stripped value."""
    if v is None:
        return None
    v = v.strip()
    return v if v else None


def _plural(count: int, singular: str, plural: str) -> str:
    return f"{count} {singular if count == 1 else plural}"


def _surrogate_or_404(cur, surrogate_id: int) -> dict:
    cur.execute(
        f"SELECT {_SELECT_FIELDS} FROM biomedical_concept_surrogate bcs WHERE bcs.id=?",
        (surrogate_id,),
    )
    row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Surrogate not found")
    return dict(zip(_FIELDS, row))


def _list_surrogates(cur) -> list:
    """Every surrogate definition, with its concept group uid."""
    cur.execute(
        f"SELECT {_SELECT_FIELDS}, bcs.concept_group_uid"
        " FROM biomedical_concept_surrogate bcs ORDER BY bcs.id"
    )
    return [dict(zip((*_FIELDS, "concept_group_uid"), r)) for r in cur.fetchall()]


def _surrogate_usage(cur) -> dict:
    """{surrogate_uid: [(soa_id, soa name, activity_id, activity_uid,
    activity name)]}.

    Assignments whose activity is gone (#444) have activity_id and
    activity name None.
    """
    cur.execute(
        "SELECT asr.surrogate_uid, asr.soa_id, s.name, a.id, asr.activity_uid,"
        " a.name"
        " FROM activity_surrogate asr"
        " JOIN soa s ON s.id=asr.soa_id"
        " LEFT JOIN activity a"
        " ON a.soa_id=asr.soa_id AND a.activity_uid=asr.activity_uid"
        " ORDER BY asr.soa_id, asr.activity_uid"
    )
    usage: dict = {}
    for uid, *assignment in cur.fetchall():
        usage.setdefault(uid, []).append(tuple(assignment))
    return usage


def _delete_warning(name: str, assignments: list) -> str:
    """The confirm text for deleting a surrogate: which studies it changes."""
    if not assignments:
        return f"Delete surrogate '{name}'? No study uses it."
    studies = {}
    for soa_id, soa_name, *_ in assignments:
        studies[soa_id] = soa_name or ""
    return (
        f"Delete surrogate '{name}'? It is used by"
        f" {_plural(len(assignments), 'activity', 'activities')} in"
        f" {_plural(len(studies), 'study', 'studies')}"
        f" ({', '.join(studies[k] for k in sorted(studies))})."
        " Deleting it removes it from those activities. This cannot be undone."
    )


# ---------------------------------------------------------------------------
# Shared — create / update / delete, each audited in its transaction
# ---------------------------------------------------------------------------


def _create_surrogate(cur, name: str, label, description, reference) -> dict:
    name = (name or "").strip()
    if not name:
        raise HTTPException(400, "Surrogate name required")
    uid = get_next_bc_surrogate_uid(cur)
    values = (name, _nz(label), _nz(description), _nz(reference))
    cur.execute(
        "INSERT INTO biomedical_concept_surrogate (surrogate_uid,"
        " name, label, description, reference) VALUES (?,?,?,?,?)",
        (uid, *values),
    )
    after = dict(zip(_FIELDS, (cur.lastrowid, uid, *values)))
    _record_bc_surrogate_audit(
        None, "create", after["id"], before=None, after=after, cur=cur
    )
    return after


def _update_surrogate(cur, surrogate_id: int, changes: dict) -> dict:
    """Apply changes (already normalised) to the definition, audited."""
    before = _surrogate_or_404(cur, surrogate_id)
    after = {**before, **changes}
    if not after["name"]:
        after["name"] = before["name"]
    cur.execute(
        "UPDATE biomedical_concept_surrogate SET name=?, label=?,"
        " description=?, reference=? WHERE id=?",
        (
            after["name"],
            after["label"],
            after["description"],
            after["reference"],
            surrogate_id,
        ),
    )
    _record_bc_surrogate_audit(
        None, "update", surrogate_id, before=before, after=after, cur=cur
    )
    return after


def _delete_surrogate(cur, surrogate_id: int) -> None:
    """Delete a surrogate and its assignments in every study.

    Each assigned activity gets a remove_surrogate entry in its
    study, and the surrogate's own delete entry lists the activities
    and studies it was removed from. Raises 404 for an unknown id.
    """
    surrogate = _surrogate_or_404(cur, surrogate_id)
    uid, name = surrogate["surrogate_uid"], surrogate["name"]
    cur.execute(
        "SELECT asr.soa_id, asr.activity_uid, a.id, asr.concept_group_uid"
        " FROM activity_surrogate asr LEFT JOIN activity a"
        " ON a.soa_id=asr.soa_id AND a.activity_uid=asr.activity_uid"
        " WHERE asr.surrogate_uid=? ORDER BY asr.soa_id, asr.activity_uid",
        (uid,),
    )
    links = cur.fetchall()
    for soa_id, _, activity_id, group_uid in links:
        if activity_id is None:
            continue  # a link left behind by an activity delete (#444)
        _record_activity_audit(
            soa_id,
            "remove_surrogate",
            activity_id,
            before={
                "surrogate_uid": uid,
                "name": name,
                "concept_group_uid": group_uid,
                "reason": "surrogate deleted",
            },
            after=None,
            cur=cur,
        )
    cur.execute("DELETE FROM activity_surrogate WHERE surrogate_uid=?", (uid,))
    cur.execute("DELETE FROM biomedical_concept_surrogate WHERE id=?", (surrogate_id,))
    _record_bc_surrogate_audit(
        None,
        "delete",
        surrogate_id,
        before={
            "id": surrogate_id,
            "surrogate_uid": uid,
            "name": name,
            "activities": [
                {"soa_id": soa_id, "activity_uid": activity_uid}
                for soa_id, activity_uid, _, _ in links
            ],
            "affected_soa_ids": sorted({link[0] for link in links}),
        },
        after=None,
        cur=cur,
    )


# ---------------------------------------------------------------------------
# API — definitions (workbench-wide)
# ---------------------------------------------------------------------------


@router.get("/bc-surrogates", response_class=JSONResponse, response_model=None)
def list_bc_surrogates():
    conn = _connect()
    try:
        return _list_surrogates(conn.cursor())
    finally:
        conn.close()


@router.post("/bc-surrogates", response_class=JSONResponse, response_model=None)
def create_bc_surrogate(payload: BCSurrogateCreate):
    conn = _connect()
    try:
        after = _create_surrogate(
            conn.cursor(),
            payload.name,
            payload.label,
            payload.description,
            payload.reference,
        )
        conn.commit()
    finally:
        conn.close()
    return after


@router.patch(
    "/bc-surrogates/{surrogate_id}", response_class=JSONResponse, response_model=None
)
def update_bc_surrogate(surrogate_id: int, payload: BCSurrogateUpdate):
    changes = {
        field: _nz(value)
        for field, value in payload.model_dump(exclude_unset=True).items()
        if value is not None
    }
    conn = _connect()
    try:
        after = _update_surrogate(conn.cursor(), surrogate_id, changes)
        conn.commit()
    finally:
        conn.close()
    return after


@router.delete(
    "/bc-surrogates/{surrogate_id}", response_class=JSONResponse, response_model=None
)
def delete_bc_surrogate(surrogate_id: int):
    conn = _connect()
    try:
        _delete_surrogate(conn.cursor(), surrogate_id)
        conn.commit()
    finally:
        # Closing without a commit rolls the delete and its audit back.
        conn.close()
    return {"deleted": True, "id": surrogate_id}


@router.get(
    "/soa/{soa_id}/bc-surrogates", response_class=JSONResponse, response_model=None
)
def list_soa_bc_surrogates(soa_id: int):
    """The surrogates assigned to an activity in this study."""
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            f"SELECT DISTINCT {_SELECT_FIELDS} FROM biomedical_concept_surrogate bcs"
            " JOIN activity_surrogate asr ON asr.surrogate_uid=bcs.surrogate_uid"
            " WHERE asr.soa_id=? ORDER BY bcs.id",
            (soa_id,),
        )
        return [dict(zip(_FIELDS, r)) for r in cur.fetchall()]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Shared — link / unlink an activity, each audited in its transaction
# ---------------------------------------------------------------------------


def _activity_uid_or_404(cur, soa_id: int, activity_id: int) -> str:
    cur.execute(
        "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Activity not found")
    return row[0]


def _link_surrogate(
    cur,
    soa_id: int,
    activity_id: int,
    activity_uid: str,
    surrogate_uid: str,
    name: Optional[str],
) -> None:
    """Link a surrogate to an activity; audit it if a link was added."""
    cur.execute(
        "INSERT OR IGNORE INTO activity_surrogate (soa_id, activity_uid,"
        " surrogate_uid) VALUES (?,?,?)",
        (soa_id, activity_uid, surrogate_uid),
    )
    if cur.rowcount:
        _record_activity_audit(
            soa_id,
            "add_surrogate",
            activity_id,
            before=None,
            after={"surrogate_uid": surrogate_uid, "name": name},
            cur=cur,
        )


def _unlink_surrogate(
    cur,
    soa_id: int,
    activity_id: int,
    activity_uid: str,
    surrogate_uid: str,
    name: Optional[str],
) -> None:
    """Unlink a surrogate from an activity; audit it if a link existed.

    The entry keeps the link's concept_group_uid, so a surrogate a
    concept group added shows where it came from.
    """
    cur.execute(
        "SELECT concept_group_uid FROM activity_surrogate"
        " WHERE soa_id=? AND activity_uid=? AND surrogate_uid=?",
        (soa_id, activity_uid, surrogate_uid),
    )
    row = cur.fetchone()
    if row is None:
        return
    cur.execute(
        "DELETE FROM activity_surrogate"
        " WHERE soa_id=? AND activity_uid=? AND surrogate_uid=?",
        (soa_id, activity_uid, surrogate_uid),
    )
    _record_activity_audit(
        soa_id,
        "remove_surrogate",
        activity_id,
        before={
            "surrogate_uid": surrogate_uid,
            "name": name,
            "concept_group_uid": row[0],
        },
        after=None,
        cur=cur,
    )


# ---------------------------------------------------------------------------
# API — link / unlink surrogate ↔ activity (per study)
# ---------------------------------------------------------------------------


@router.post(
    "/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}",
    response_class=JSONResponse,
    response_model=None,
)
def link_surrogate_to_activity(soa_id: int, activity_id: int, surrogate_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        activity_uid = _activity_uid_or_404(cur, soa_id, activity_id)
        surrogate = _surrogate_or_404(cur, surrogate_id)
        surrogate_uid = surrogate["surrogate_uid"]
        _link_surrogate(
            cur, soa_id, activity_id, activity_uid, surrogate_uid, surrogate["name"]
        )
        conn.commit()
    finally:
        conn.close()
    return {
        "linked": True,
        "activity_uid": activity_uid,
        "surrogate_uid": surrogate_uid,
    }


@router.delete(
    "/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}",
    response_class=JSONResponse,
    response_model=None,
)
def unlink_surrogate_from_activity(soa_id: int, activity_id: int, surrogate_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        activity_uid = _activity_uid_or_404(cur, soa_id, activity_id)
        surrogate = _surrogate_or_404(cur, surrogate_id)
        surrogate_uid = surrogate["surrogate_uid"]
        _unlink_surrogate(
            cur, soa_id, activity_id, activity_uid, surrogate_uid, surrogate["name"]
        )
        conn.commit()
    finally:
        conn.close()
    return {
        "unlinked": True,
        "activity_uid": activity_uid,
        "surrogate_uid": surrogate_uid,
    }


# ---------------------------------------------------------------------------
# UI — workbench-wide management page (form POST → redirect)
# ---------------------------------------------------------------------------

_PAGE = "/ui/bc-surrogates"


def _surrogate_uses(assignments: list) -> list:
    """[(soa_id, activity)] for each assignment, by soa_id then name.

    The activity is its name, or its uid when the activity is gone
    (#444). The page (#470) and the CSV (#466) both list uses so.
    """
    return sorted(
        (
            (soa_id, activity_name or activity_uid)
            for soa_id, _, _, activity_uid, activity_name in assignments
        ),
        key=lambda use: (use[0], use[1].casefold()),
    )


def _surrogates_with_usage(cur) -> list:
    """Every surrogate with its group name, ``assignments`` (as
    _surrogate_usage gives them) and ``uses`` (_surrogate_uses)."""
    surrogates = _list_surrogates(cur)
    usage = _surrogate_usage(cur)
    cur.execute("SELECT concept_group_uid, name FROM concept_group")
    group_names = dict(cur.fetchall())
    for s in surrogates:
        s["assignments"] = usage.get(s["surrogate_uid"], [])
        s["uses"] = _surrogate_uses(s["assignments"])
        s["group_name"] = group_names.get(s["concept_group_uid"])
    return surrogates


_EXPORT_FIELDS = [
    "surrogate_uid",
    "name",
    "label",
    "description",
    "reference",
    "concept_group_uid",
    "concept_group_name",
    "used_in",
]


def _surrogates_csv_rows(surrogates: list) -> list:
    """One row per surrogate, by name; uses joined as on the page."""
    return [
        {
            "surrogate_uid": s["surrogate_uid"],
            "name": s["name"],
            "label": s["label"] or "",
            "description": s["description"] or "",
            "reference": s["reference"] or "",
            "concept_group_uid": s["concept_group_uid"] or "",
            "concept_group_name": s["group_name"] or "",
            "used_in": "; ".join(f"{soa_id}: {name}" for soa_id, name in s["uses"]),
        }
        for s in sorted(surrogates, key=lambda sur: (sur["name"].casefold(), sur["id"]))
    ]


@ui_router.get("/ui/bc-surrogates/export/csv")
def ui_export_bc_surrogates_csv():
    """Download every surrogate and where it is used as CSV (#466)."""
    conn = _connect()
    try:
        surrogates = _surrogates_with_usage(conn.cursor())
    finally:
        conn.close()
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=_EXPORT_FIELDS)
    writer.writeheader()
    # Names and descriptions are free text (#476).
    writer.writerows(csv_safe_row(row) for row in _surrogates_csv_rows(surrogates))
    return StreamingResponse(
        io.BytesIO(out.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="bc_surrogates.csv"'},
    )


@ui_router.get("/ui/bc-surrogates", response_class=HTMLResponse)
def ui_list_bc_surrogates(request: Request):
    conn = _connect()
    try:
        surrogates = _surrogates_with_usage(conn.cursor())
    finally:
        conn.close()
    for s in surrogates:
        s["delete_warning"] = _delete_warning(s["name"], s["assignments"])
    return templates.TemplateResponse(
        request,
        "bc_surrogates.html",
        {"request": request, "surrogates": surrogates},
    )


@ui_router.post("/ui/bc-surrogates/create", response_class=HTMLResponse)
def ui_create_bc_surrogate(
    name: str = Form(...),
    label: str = Form(""),
    description: str = Form(""),
    reference: str = Form(""),
):
    conn = _connect()
    try:
        _create_surrogate(conn.cursor(), name, label, description, reference)
        conn.commit()
    finally:
        conn.close()
    return RedirectResponse(_PAGE, status_code=303)


@ui_router.post("/ui/bc-surrogates/{surrogate_id}/update", response_class=HTMLResponse)
def ui_update_bc_surrogate(
    surrogate_id: int,
    name: str = Form(...),
    label: str = Form(""),
    description: str = Form(""),
    reference: str = Form(""),
):
    changes = {
        "name": _nz(name),
        "label": _nz(label),
        "description": _nz(description),
        "reference": _nz(reference),
    }
    conn = _connect()
    try:
        _update_surrogate(conn.cursor(), surrogate_id, changes)
        conn.commit()
    finally:
        conn.close()
    return RedirectResponse(_PAGE, status_code=303)


@ui_router.post("/ui/bc-surrogates/{surrogate_id}/delete", response_class=HTMLResponse)
def ui_delete_bc_surrogate(surrogate_id: int):
    conn = _connect()
    try:
        _delete_surrogate(conn.cursor(), surrogate_id)
        conn.commit()
    finally:
        # Closing without a commit rolls the delete and its audit back.
        conn.close()
    return RedirectResponse(_PAGE, status_code=303)


# ---------------------------------------------------------------------------
# UI — HTMX add/remove surrogate link on activity (returns concepts_cell partial)
# ---------------------------------------------------------------------------


def _render_concepts_cell(request: Request, soa_id: int, activity_id: int):
    """Re-render the concepts_cell partial after a surrogate/group link/unlink."""
    conn = _connect()
    cur = conn.cursor()

    # Fetch activity uid
    cur.execute(
        "SELECT activity_uid FROM activity WHERE id=? AND soa_id=?",
        (activity_id, soa_id),
    )
    act_row = cur.fetchone()
    if not act_row:
        conn.close()
        raise HTTPException(404, "Activity not found")
    activity_uid = act_row[0]

    # Fetch linked BC concepts (include concept_group_uid, group name,
    # and bc_category_name)
    cur.execute("PRAGMA table_info(activity_concept)")
    ac_cols = {r[1] for r in cur.fetchall()}
    has_group_uid = "concept_group_uid" in ac_cols
    has_category = "bc_category_name" in ac_cols
    if has_group_uid and has_category:
        cur.execute(
            "SELECT ac.concept_code, ac.concept_title, ac.concept_group_uid, "
            "cg.name AS group_name, cg.cdisc_scheme_name, ac.bc_category_name, "
            "cg.withdrawn_at "
            "FROM activity_concept ac "
            "LEFT JOIN concept_group cg ON cg.concept_group_uid=ac.concept_group_uid "
            "WHERE ac.activity_id=? AND ac.soa_id=? "
            "ORDER BY ac.bc_category_name NULLS LAST, "
            "ac.concept_group_uid NULLS LAST, ac.id",
            (activity_id, soa_id),
        )
        selected_list = [
            {
                "code": r[0],
                "title": r[1],
                "dss_title": "",
                "dss_href": "",
                "concept_group_uid": r[2],
                "group_name": r[3],
                "cdisc_scheme_name": r[4],
                "bc_category_name": r[5],
                "group_withdrawn": bool(r[6]),
            }
            for r in cur.fetchall()
        ]
    elif has_group_uid:
        cur.execute(
            "SELECT ac.concept_code, ac.concept_title, ac.concept_group_uid, "
            "cg.name AS group_name, cg.cdisc_scheme_name, cg.withdrawn_at "
            "FROM activity_concept ac "
            "LEFT JOIN concept_group cg ON cg.concept_group_uid=ac.concept_group_uid "
            "WHERE ac.activity_id=? AND ac.soa_id=? "
            "ORDER BY ac.concept_group_uid NULLS LAST, ac.id",
            (activity_id, soa_id),
        )
        selected_list = [
            {
                "code": r[0],
                "title": r[1],
                "dss_title": "",
                "dss_href": "",
                "concept_group_uid": r[2],
                "group_name": r[3],
                "cdisc_scheme_name": r[4],
                "bc_category_name": None,
                "group_withdrawn": bool(r[5]),
            }
            for r in cur.fetchall()
        ]
    else:
        cur.execute(
            "SELECT concept_code, concept_title "
            "FROM activity_concept WHERE activity_id=? AND soa_id=?",
            (activity_id, soa_id),
        )
        selected_list = [
            {
                "code": r[0],
                "title": r[1],
                "dss_title": "",
                "dss_href": "",
                "concept_group_uid": None,
                "group_name": None,
                "cdisc_scheme_name": None,
                "bc_category_name": None,
            }
            for r in cur.fetchall()
        ]
    selected_codes = [c["code"] for c in selected_list]

    # Fetch linked surrogates (include concept_group_uid and group name)
    cur.execute(
        "SELECT bcs.id, bcs.surrogate_uid, bcs.name, bcs.label,"
        " asr.concept_group_uid, cg.name AS group_name, cg.cdisc_scheme_name,"
        " cg.withdrawn_at "
        "FROM activity_surrogate asr "
        "JOIN biomedical_concept_surrogate bcs "
        "ON bcs.surrogate_uid=asr.surrogate_uid "
        "LEFT JOIN concept_group cg "
        "ON cg.concept_group_uid=asr.concept_group_uid "
        "WHERE asr.activity_uid=? AND asr.soa_id=? "
        "ORDER BY asr.concept_group_uid NULLS LAST, asr.id",
        (activity_uid, soa_id),
    )
    selected_surrogate_list = [
        {
            "id": r[0],
            "surrogate_uid": r[1],
            "name": r[2],
            "label": r[3],
            "concept_group_uid": r[4],
            "group_name": r[5],
            "cdisc_scheme_name": r[6],
            "group_withdrawn": bool(r[7]),
        }
        for r in cur.fetchall()
    ]
    selected_surrogate_uids = [s["surrogate_uid"] for s in selected_surrogate_list]

    # Every surrogate on the workbench, for the dropdown (#467)
    cur.execute(
        "SELECT id, surrogate_uid, name, label "
        "FROM biomedical_concept_surrogate ORDER BY id"
    )
    surrogates = [
        {"id": r[0], "surrogate_uid": r[1], "name": r[2], "label": r[3]}
        for r in cur.fetchall()
    ]

    # Fetch CDISC BC categories list (for the dropdown)
    from ..services.concepts import (
        fetch_biomedical_concept_categories as _fetch_categories,
    )

    bc_categories_list = _fetch_categories()
    activity_category_names = list(
        {c["bc_category_name"] for c in selected_list if c.get("bc_category_name")}
    )

    # Fetch all concept groups (for the dropdown), organized into
    # CDISC-scheme + Custom Concept Groups sections.
    from ..services.concepts import _get_concept_group_sections

    concept_groups = _get_concept_group_sections()
    activity_group_uids = list(
        {c["concept_group_uid"] for c in selected_list if c["concept_group_uid"]}
        | {
            s["concept_group_uid"]
            for s in selected_surrogate_list
            if s["concept_group_uid"]
        }
    )
    conn.close()

    # Fetch BC concepts list (for the dropdown)
    from ..services.concepts import fetch_biomedical_concepts as _app_fetch_concepts

    concepts = _app_fetch_concepts()

    return templates.TemplateResponse(
        request,
        "concepts_cell.html",
        {
            "request": request,
            "soa_id": soa_id,
            "activity_id": activity_id,
            "selected_list": selected_list,
            "selected_codes": selected_codes,
            "selected_surrogate_list": selected_surrogate_list,
            "selected_surrogate_uids": selected_surrogate_uids,
            "concepts": concepts,
            "surrogates": surrogates,
            "concept_groups": concept_groups,
            "activity_group_uids": activity_group_uids,
            "bc_categories_list": bc_categories_list,
            "activity_category_names": activity_category_names,
            "edit": False,
        },
    )


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/bc-surrogates/add",
    response_class=HTMLResponse,
)
def ui_add_surrogate_to_activity(
    request: Request,
    soa_id: int,
    activity_id: int,
    surrogate_uid: str = Form(...),
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        activity_uid = _activity_uid_or_404(cur, soa_id, activity_id)
        cur.execute(
            "SELECT name FROM biomedical_concept_surrogate WHERE surrogate_uid=?",
            (surrogate_uid,),
        )
        row = cur.fetchone()
        if not row:
            raise HTTPException(404, "Surrogate not found")
        _link_surrogate(cur, soa_id, activity_id, activity_uid, surrogate_uid, row[0])
        conn.commit()
    finally:
        conn.close()
    return _render_concepts_cell(request, soa_id, activity_id)


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/bc-surrogates/remove",
    response_class=HTMLResponse,
)
def ui_remove_surrogate_from_activity(
    request: Request,
    soa_id: int,
    activity_id: int,
    surrogate_uid: str = Form(...),
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        activity_uid = _activity_uid_or_404(cur, soa_id, activity_id)
        cur.execute(
            "SELECT name FROM biomedical_concept_surrogate WHERE surrogate_uid=?",
            (surrogate_uid,),
        )
        row = cur.fetchone()
        _unlink_surrogate(
            cur,
            soa_id,
            activity_id,
            activity_uid,
            surrogate_uid,
            row[0] if row else None,
        )
        conn.commit()
    finally:
        conn.close()
    return _render_concepts_cell(request, soa_id, activity_id)
