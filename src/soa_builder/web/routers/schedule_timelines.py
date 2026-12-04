from ..errors import REMOTE_PAYLOAD_ERRORS
import logging
import os
from typing import Optional

from fastapi import APIRouter, HTTPException, Request, Form
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from starlette.concurrency import run_in_threadpool

from ..audit import _record_schedule_timeline_audit
from ..codelist_config import (
    TIMING_RELATIVE_TO_FROM_CODELIST,
    TIMING_TYPE_CODELIST,
)
from ..db import _connect
from ..schemas import ScheduleTimelineUpdate, ScheduleTimelineCreate
from ..utils import (
    soa_exists,
    get_scheduled_activity_instance,
    get_schedule_timeline,
    get_encounter_id,
    get_next_timeline_uid,
    get_epoch_uid,
    get_study_timing_type,
    read_form_fields,
    redirect_url_from_referer as _redirect_url,
)
from .condition_assignments import list_condition_assignments
from .decision_instances import list_decision_instances
from .instances import list_instances
from ..utils import KEEP_CURRENT
from .timings import list_timings


router = APIRouter()
logger = logging.getLogger("soa_builder.web.routers.schedule_timelines")
templates = Jinja2Templates(
    directory=os.path.join(os.path.dirname(__file__), "..", "templates")
)
# _timings_section.html renders a keep-current option (see timings.py).
templates.env.globals["KEEP_CURRENT"] = KEEP_CURRENT


def _nz(s: Optional[str]) -> Optional[str]:
    s = (s or "").strip()
    return s or None


def _to_bool(v: Optional[str]) -> bool:
    if v is None:
        return False
    return v.strip().lower() in {"1", "true", "on", "yes"}


def _assert_main_unique(soa_id: int, exclude_id: Optional[int] = None) -> None:
    """Ensure only one schedule timeline is marked as main for an SOA"""
    conn = _connect()
    cur = conn.cursor()
    if exclude_id is None:
        cur.execute(
            "SELECT id FROM schedule_timelines WHERE soa_id=? AND main_timeline=1 LIMIT 1",
            (soa_id,),
        )
    else:
        cur.execute(
            "SELECT id FROM schedule_timelines WHERE soa_id=? AND main_timeline=1 AND id!=? LIMIT 1",
            (soa_id, exclude_id),
        )
    row = cur.fetchone()
    conn.close()
    if row:
        raise HTTPException(400, "Only one main_timeline can exist in a SOA")


# API endpoint to list schedule timelines for an SOA
def list_schedule_timelines(soa_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        """SELECT id,schedule_timeline_uid,name,label,description,main_timeline,entry_condition,
        entry_id,exit_id,order_index FROM schedule_timelines WHERE soa_id=? ORDER BY order_index,id""",
        (soa_id,),
    )
    rows = [
        {
            "id": r[0],
            "schedule_timeline_uid": r[1],
            "name": r[2],
            "label": r[3],
            "description": r[4],
            "main_timeline": bool(r[5]) if r[5] is not None else False,
            "entry_condition": r[6],
            "entry_id": r[7],
            "exit_id": r[8],
            "order_index": r[9],
        }
        for r in cur.fetchall()
    ]
    conn.close()
    return rows


# UI code to list schedule timelines in an SOA
@router.get("/ui/soa/{soa_id}/schedule_timelines", response_class=HTMLResponse)
def ui_list_schedule_timelines(request: Request, soa_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    schedule_timelines = list_schedule_timelines(soa_id)
    instance_options = get_scheduled_activity_instance(soa_id)

    # Study metadata
    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT study_id, study_label, study_description, name, created_at FROM soa WHERE id=?",
        (soa_id,),
    )
    meta_row = cur.fetchone()
    conn.close()
    study_id, study_label, study_description, study_name, study_created_at = meta_row
    study_meta = {
        "study_id": study_id,
        "study_label": study_label,
        "study_description": study_description,
        "study_name": study_name,
        "study_created_at": study_created_at,
    }

    return templates.TemplateResponse(
        request,
        "schedule_timelines.html",
        {
            "request": request,
            "soa_id": soa_id,
            "schedule_timelines": schedule_timelines,
            "instance_options": instance_options,
            **study_meta,
        },
    )


# UI combined study timing page (schedule timelines + instances + timings)
@router.get("/ui/soa/{soa_id}/study_timing", response_class=HTMLResponse)
def ui_study_timing(request: Request, soa_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    # Schedule timelines data
    schedule_timelines = list_schedule_timelines(soa_id)
    instance_options = get_scheduled_activity_instance(soa_id)

    # Instances data
    instances = list_instances(soa_id)
    decision_instances = list_decision_instances(soa_id)
    encounter_options = get_encounter_id(soa_id)
    epoch_options = get_epoch_uid(soa_id)
    schedule_timelines_options = get_schedule_timeline(soa_id)
    conditions = list_condition_assignments(soa_id)

    # Timings data (with code_uid -> submission_value decoding)
    timings = list_timings(soa_id)
    try:
        sv_to_code = get_study_timing_type(TIMING_TYPE_CODELIST)
    except REMOTE_PAYLOAD_ERRORS:
        sv_to_code = {}
    try:
        sv_to_code_rtf = get_study_timing_type(TIMING_RELATIVE_TO_FROM_CODELIST)
    except REMOTE_PAYLOAD_ERRORS:
        sv_to_code_rtf = {}
    code_to_sv = {v: k for k, v in (sv_to_code or {}).items()}
    code_to_sv_rtf = {v: k for k, v in (sv_to_code_rtf or {}).items()}
    conn = _connect()
    cur = conn.cursor()
    cur.execute("SELECT code_uid, code FROM code_association WHERE soa_id=?", (soa_id,))
    code_uid_to_code = {r[0]: r[1] for r in cur.fetchall() if r[0]}
    cur.execute(
        "SELECT study_id, study_label, study_description, name, created_at FROM soa WHERE id=?",
        (soa_id,),
    )
    meta_row = cur.fetchone()
    conn.close()
    for t in timings:
        sv = None
        cu = t.get("type")
        if cu and cu in code_uid_to_code:
            sv = code_to_sv.get(str(code_uid_to_code.get(cu)))
        t["type_submission_value"] = sv
        rtf_sv = None
        rtf_cu = t.get("relative_to_from")
        if rtf_cu and rtf_cu in code_uid_to_code:
            rtf_sv = code_to_sv_rtf.get(str(code_uid_to_code.get(rtf_cu)))
        t["relative_to_from_submission_value"] = rtf_sv
    timing_type_options = sorted(sv_to_code.keys()) if sv_to_code else []
    relative_to_from_options = sorted(sv_to_code_rtf.keys()) if sv_to_code_rtf else []

    study_id, study_label, study_description, study_name, study_created_at = meta_row
    study_meta = {
        "study_id": study_id,
        "study_label": study_label,
        "study_description": study_description,
        "study_name": study_name,
        "study_created_at": study_created_at,
    }

    return templates.TemplateResponse(
        request,
        "study_timing.html",
        {
            "request": request,
            "soa_id": soa_id,
            "schedule_timelines": schedule_timelines,
            "instances": instances,
            "conditions": conditions,
            "decision_instances": decision_instances,
            "timings": timings,
            "instance_options": instance_options,
            "encounter_options": encounter_options,
            "epoch_options": epoch_options,
            "schedule_timelines_options": schedule_timelines_options,
            "timing_type_options": timing_type_options,
            "relative_to_from_options": relative_to_from_options,
            **study_meta,
        },
    )


# API endpoint for creating a schedule timeline in an SOA
@router.post(
    "/soa/{soa_id}/schedule_timelines",
    response_class=JSONResponse,
    status_code=201,
    response_model=None,
)
def create_schedule_timeline(soa_id: int, payload: ScheduleTimelineCreate):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    name = (payload.name).strip()
    if not name:
        raise HTTPException(400, "Schedule Timeline name is required")

    if payload.main_timeline:
        _assert_main_unique(soa_id)

    conn = _connect()
    cur = conn.cursor()
    # Take the write lock before checking again: two requests can both
    # pass the check above, and only one may add the main timeline.
    cur.execute("BEGIN IMMEDIATE")
    if payload.main_timeline:
        cur.execute(
            "SELECT 1 FROM schedule_timelines WHERE soa_id=? AND main_timeline=1",
            (soa_id,),
        )
        if cur.fetchone():
            conn.rollback()
            conn.close()
            raise HTTPException(400, "Only one main_timeline can exist in a SOA")
    cur.execute(
        "SELECT COALESCE(MAX(order_index),0) FROM schedule_timelines WHERE soa_id=?",
        (soa_id,),
    )
    next_ord = (cur.fetchone() or [0])[0] + 1
    # Draw from the durable uid_counter so freed numbers are never reused
    new_uid = get_next_timeline_uid(cur, soa_id)
    cur.execute(
        """INSERT INTO schedule_timelines (soa_id,schedule_timeline_uid,name,label,description,main_timeline,
        entry_condition,entry_id,exit_id,order_index) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            soa_id,
            new_uid,
            name,
            _nz(payload.label),
            _nz(payload.description),
            1 if payload.main_timeline else 0,
            _nz(payload.entry_condition),
            _nz(payload.entry_id),
            _nz(payload.exit_id),
            next_ord,
        ),
    )
    schedule_timeline_id = cur.lastrowid
    conn.commit()
    conn.close()
    after = {
        "id": schedule_timeline_id,
        "schedule_timeline_uid": new_uid,
        "name": name,
        "label": (payload.label or "").strip() or None,
        "description": (payload.description or "").strip() or None,
        "main_timeline": bool(payload.main_timeline),
        "entry_condition": (payload.entry_condition or "").strip() or None,
        "entry_id": (payload.entry_id or "").strip() or None,
        "exit_id": (payload.exit_id or "").strip() or None,
    }
    _record_schedule_timeline_audit(
        soa_id, "create", schedule_timeline_id, before=None, after=after
    )
    return after


# UI code to create a schedule timeline for an SOA
@router.post("/ui/soa/{soa_id}/schedule_timelines/create")
def ui_create_schedule_timeline(
    request: Request,
    soa_id: int,
    name: str = Form(...),
    label: Optional[str] = Form(None),
    description: Optional[str] = Form(None),
    main_timeline: Optional[str] = Form(None),
    entry_condition: Optional[str] = Form(None),
    entry_id: Optional[str] = Form(None),
    exit_id: Optional[str] = Form(None),
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    payload = ScheduleTimelineCreate(
        name=name,
        label=label,
        description=description,
        main_timeline=_to_bool(main_timeline),
        entry_condition=entry_condition,
        entry_id=entry_id,
        exit_id=exit_id,
    )
    create_schedule_timeline(soa_id, payload)
    return RedirectResponse(
        url=_redirect_url(request, f"/ui/soa/{int(soa_id)}/schedule_timelines"),
        status_code=303,
    )


# API endpoint to update a schedule timeline for an SOA
@router.patch(
    "/soa/{soa_id}/schedule_timelines/{schedule_timeline_id}",
    response_class=JSONResponse,
    response_model=None,
)
def update_schedule_timeline(
    soa_id: int, schedule_timeline_id: int, payload: ScheduleTimelineUpdate
):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        """SELECT id,schedule_timeline_uid,name,label,description,main_timeline,entry_condition,
        entry_id,exit_id,order_index FROM schedule_timelines WHERE soa_id=? AND id=?""",
        (
            soa_id,
            schedule_timeline_id,
        ),
    )
    row = cur.fetchone()
    if not row:
        conn.close()
        raise HTTPException(404, f"Schedule Timeline={schedule_timeline_id} not found")

    before = {
        "id": row[0],
        "schedule_timeline_uid": row[1],
        "name": row[2],
        "label": row[3],
        "description": row[4],
        "main_timeline": bool(row[5]),
        "entry_condition": row[6],
        "entry_id": row[7],
        "exit_id": row[8],
        "order_index": row[9],
    }
    new_name = payload.name if payload.name is not None else before["name"]
    new_label = payload.label if payload.label is not None else before["label"]
    new_description = (
        payload.description
        if payload.description is not None
        else before["description"]
    )
    new_main_timeline = (
        payload.main_timeline
        if payload.main_timeline is not None
        else before["main_timeline"]
    )

    # Enforce uniqueness for main timeline (exclude the current row)
    if bool(new_main_timeline):
        _assert_main_unique(soa_id, exclude_id=schedule_timeline_id)

    new_entry_condition = (
        payload.entry_condition
        if payload.entry_condition is not None
        else before["entry_condition"]
    )
    if payload.entry_id is not None:
        new_entry_id = _nz(payload.entry_id)
    else:
        new_entry_id = before["entry_id"]

    if payload.exit_id is not None:
        new_exit_id = _nz(payload.exit_id)
    else:
        new_exit_id = before["exit_id"]

    cur.execute(
        """
        UPDATE schedule_timelines SET name=?, label=?, description=?, main_timeline=?, entry_condition=?,
        entry_id=?, exit_id=? WHERE id=? AND soa_id=?
        """,
        (
            _nz(new_name),
            _nz(new_label),
            _nz(new_description),
            1 if new_main_timeline else 0,
            _nz(new_entry_condition),
            new_entry_id,
            new_exit_id,
            schedule_timeline_id,
            soa_id,
        ),
    )
    conn.commit()
    cur.execute(
        """SELECT id,schedule_timeline_uid,name,label,description,main_timeline,entry_condition,
        entry_id,exit_id,order_index FROM schedule_timelines WHERE soa_id=? AND id=?""",
        (
            soa_id,
            schedule_timeline_id,
        ),
    )
    r = cur.fetchone()
    conn.close()
    after = {
        "id": r[0],
        "schedule_timeline_uid": r[1],
        "name": r[2],
        "label": r[3],
        "description": r[4],
        "main_timeline": bool(r[5]),
        "entry_condition": r[6],
        "entry_id": r[7],
        "exit_id": r[8],
    }
    mutable = [
        "name",
        "label",
        "description",
        "main_timeline",
        "entry_condition",
        "entry_id",
        "exit_id",
    ]
    updated_fields = [
        f for f in mutable if (before.get(f) or None) != (after.get(f) or None)
    ]
    _record_schedule_timeline_audit(
        soa_id,
        "update",
        schedule_timeline_id,
        before=before,
        after={**after, "updated_fields": updated_fields},
    )
    return {**after, "updated_fields": updated_fields}


# UI code to update a Schedule Timeline for an SOA
@router.post("/ui/soa/{soa_id}/schedule_timelines/{schedule_timeline_id}/update")
async def ui_update_schedule_timeline(
    request: Request, soa_id: int, schedule_timeline_id: int
):
    # A field sent empty clears it; one not sent is left unchanged (see
    # read_form_fields). An unticked main_timeline checkbox is not sent
    # at all, so its absence means False.
    fields = await read_form_fields(
        request,
        (
            "name",
            "label",
            "description",
            "main_timeline",
            "entry_condition",
            "entry_id",
            "exit_id",
        ),
    )
    name = (fields.get("name") or "").strip()
    if not name:
        raise HTTPException(400, "Name is required")
    payload = ScheduleTimelineUpdate(
        name=name,
        label=fields.get("label"),
        description=fields.get("description"),
        main_timeline=_to_bool(fields.get("main_timeline")),
        entry_condition=fields.get("entry_condition"),
        entry_id=fields.get("entry_id"),
        exit_id=fields.get("exit_id"),
    )
    await run_in_threadpool(
        update_schedule_timeline, soa_id, schedule_timeline_id, payload
    )
    return RedirectResponse(
        url=_redirect_url(request, f"/ui/soa/{int(soa_id)}/schedule_timelines"),
        status_code=303,
    )


# API endpoint to delete a Schedule Timeline for an SOA
@router.delete(
    "/soa/{soa_id}/schedule_timelines/{schedule_timeline_id}",
    response_class=JSONResponse,
    response_model=None,
)
def delete_schedule_timeline(soa_id: int, schedule_timeline_id: int):
    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")

    conn = _connect()
    cur = conn.cursor()
    cur.execute(
        """SELECT id, schedule_timeline_uid,name,label,description,main_timeline,
        entry_condition,entry_id,exit_id FROM schedule_timelines WHERE id=? AND soa_id=?""",
        (
            schedule_timeline_id,
            soa_id,
        ),
    )
    row = cur.fetchone()
    if not row:
        conn.close()
        raise HTTPException(
            404, f"Schedule Timeline id={int(schedule_timeline_id)} not found"
        )

    before = {
        "id": row[0],
        "schedule_timeline_uid": row[1],
        "name": row[2],
        "label": row[3],
        "description": row[4],
        "main_timeline": bool(row[5]),
        "entry_condition": row[6],
        "entry_id": row[7],
        "exit_id": row[8],
    }
    cur.execute(
        "DELETE FROM schedule_timelines WHERE id=? AND soa_id=?",
        (
            schedule_timeline_id,
            soa_id,
        ),
    )
    conn.commit()
    conn.close()
    _record_schedule_timeline_audit(
        soa_id, "delete", schedule_timeline_id, before=before, after=None
    )
    return {"deleted": True, "id": schedule_timeline_id}


# UI code to delete a Schedule Timeline for an SOA
@router.post("/ui/soa/{soa_id}/schedule_timelines/{schedule_timeline_id}/delete")
def ui_delete_schedule_timeline(
    request: Request, soa_id: int, schedule_timeline_id: int
):
    delete_schedule_timeline(soa_id, schedule_timeline_id)
    return RedirectResponse(
        url=_redirect_url(request, f"/ui/soa/{int(soa_id)}/schedule_timelines"),
        status_code=303,
    )
