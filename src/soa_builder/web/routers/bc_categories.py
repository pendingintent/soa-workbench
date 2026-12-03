import logging
import os

from fastapi import APIRouter, BackgroundTasks, Form, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from ..db import _connect
from ..utils import (
    soa_exists,
)

router = APIRouter()
ui_router = APIRouter()
logger = logging.getLogger("soa_builder.web.routers.bc_categories")
templates = Jinja2Templates(
    directory=os.path.join(os.path.dirname(__file__), "..", "templates")
)


def _expand_category_to_activity(
    cur, soa_id: int, activity_id: int, category_name: str
) -> list:
    """Add every concept in a CDISC BC category to the activity.

    Skips concepts already present (any source) and audits what it
    added. Returns the added (code, concept_uid) pairs for background
    enrichment.
    """
    from ..services import concepts as concepts_service

    concepts = concepts_service.fetch_biomedical_concepts_by_category(category_name)
    return concepts_service.add_activity_concepts(
        cur,
        soa_id,
        activity_id,
        [c.get("code", "") for c in concepts],
        f"category: {category_name}",
        titles={c.get("code"): c.get("title") for c in concepts},
        category_name=category_name,
    )


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/bc-categories/add",
    response_class=HTMLResponse,
)
def ui_add_category_to_activity(
    request: Request,
    background_tasks: BackgroundTasks,
    soa_id: int,
    activity_id: int,
    category_name: str = Form(...),
):
    from ..services import concepts as concepts_service

    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM activity WHERE id=? AND soa_id=?",
            (activity_id, soa_id),
        )
        if not cur.fetchone():
            raise HTTPException(404, "Activity not found")
        added = _expand_category_to_activity(cur, soa_id, activity_id, category_name)
        conn.commit()
    finally:
        conn.close()
    concepts_service.queue_concept_enrichment(background_tasks, soa_id, added)

    from .bc_surrogates import _render_concepts_cell

    return _render_concepts_cell(request, soa_id, activity_id)


@ui_router.post(
    "/ui/soa/{soa_id}/activity/{activity_id}/bc-categories/remove",
    response_class=HTMLResponse,
)
def ui_remove_category_from_activity(
    request: Request,
    soa_id: int,
    activity_id: int,
    category_name: str = Form(...),
):
    from ..services import concepts as concepts_service

    if not soa_exists(soa_id):
        raise HTTPException(404, "SOA not found")
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM activity WHERE id=? AND soa_id=?",
            (activity_id, soa_id),
        )
        if not cur.fetchone():
            raise HTTPException(404, "Activity not found")
        concepts_service.remove_activity_concepts(
            cur,
            soa_id,
            activity_id,
            f"category: {category_name}",
            "bc_category_name=?",
            (category_name,),
        )
        conn.commit()
    finally:
        conn.close()

    from .bc_surrogates import _render_concepts_cell

    return _render_concepts_cell(request, soa_id, activity_id)
