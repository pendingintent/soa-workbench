"""Saving a timing row keeps a Type / Relative To/From the page cannot
show.

The Type and Relative To/From dropdowns list terms from the CDISC
Library. When the Library cannot be reached (no API key, offline) or
the stored term is no longer in the current CT, the row used to render
with "(none)" selected; saving the row (say, to rename the timing)
then posted the field empty, which clears it.
"""

import re

import pytest
import requests
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.routers import schedule_timelines as st_router
from soa_builder.web.routers import timings as timings_router
from soa_builder.web.utils import KEEP_CURRENT

client = TestClient(app)

_TYPES = {"Fixed Reference": "C201358", "After": "C201356"}
_RTF = {"Start to Start": "C201355"}


def _ct_available(codelist_code):
    if codelist_code == timings_router.TIMING_TYPE_CODELIST:
        return dict(_TYPES)
    return dict(_RTF)


def _ct_unreachable(codelist_code):
    raise requests.ConnectionError("CDISC Library unreachable")


def _timing_with_type(monkeypatch, name):
    monkeypatch.setattr(timings_router, "get_study_timing_type", _ct_available)
    soa_id = client.post("/soa", json={"name": name}).json()["id"]
    resp = client.post(f"/soa/{soa_id}/timings", json={"name": "T1"})
    assert resp.status_code == 201, resp.text
    t_id = resp.json()["id"]
    resp = client.post(
        f"/ui/soa/{soa_id}/timings/{t_id}/update",
        data={
            "name": "T1",
            "type_submission_value": "Fixed Reference",
            "relative_to_from_submission_value": "Start to Start",
        },
        follow_redirects=False,
    )
    assert resp.status_code == 303, resp.text
    timing = _get(soa_id, t_id)
    assert timing["type"] and timing["relative_to_from"]
    return soa_id, t_id, timing


def _get(soa_id, timing_id):
    rows = client.get(f"/soa/{soa_id}/timings").json()
    return next(r for r in rows if r["id"] == timing_id)


def _selected(page: str, select_name: str) -> list:
    """Selected values of the timing row's select (the page's last
    one; the first belongs to the create form)."""
    blocks = re.findall(rf'<select name="{select_name}".*?</select>', page, re.S)
    return re.findall(r'<option value="([^"]*)" selected', blocks[-1])


@pytest.mark.parametrize("ct", [_ct_unreachable, lambda code: {}])
def test_rename_keeps_type_when_ct_is_unavailable(monkeypatch, ct):
    soa_id, t_id, before = _timing_with_type(monkeypatch, "Keep type no CT")
    monkeypatch.setattr(timings_router, "get_study_timing_type", ct)

    page = client.get(f"/ui/soa/{soa_id}/timings").text
    assert _selected(page, "type_submission_value") == [KEEP_CURRENT]
    assert _selected(page, "relative_to_from_submission_value") == [KEEP_CURRENT]

    # What the browser posts for the row: the selected keep options.
    resp = client.post(
        f"/ui/soa/{soa_id}/timings/{t_id}/update",
        data={
            "name": "T1 renamed",
            "type_submission_value": KEEP_CURRENT,
            "relative_to_from_submission_value": KEEP_CURRENT,
        },
        follow_redirects=False,
    )

    assert resp.status_code == 303, resp.text
    after = _get(soa_id, t_id)
    assert after["name"] == "T1 renamed"
    assert after["type"] == before["type"]
    assert after["relative_to_from"] == before["relative_to_from"]


def test_type_shown_from_ct_has_no_keep_option(monkeypatch):
    soa_id, _t_id, _before = _timing_with_type(monkeypatch, "Type shown from CT")

    page = client.get(f"/ui/soa/{soa_id}/timings").text

    assert KEEP_CURRENT not in page
    assert _selected(page, "type_submission_value") == ["Fixed Reference"]


def test_choosing_none_still_clears_type(monkeypatch):
    soa_id, t_id, _before = _timing_with_type(monkeypatch, "Clear type")

    resp = client.post(
        f"/ui/soa/{soa_id}/timings/{t_id}/update",
        data={"name": "T1", "type_submission_value": ""},
        follow_redirects=False,
    )

    assert resp.status_code == 303, resp.text
    assert _get(soa_id, t_id)["type"] is None


def test_study_timing_page_also_offers_keep_option(monkeypatch):
    soa_id, _t_id, _before = _timing_with_type(monkeypatch, "Study timing keep")
    monkeypatch.setattr(st_router, "get_study_timing_type", _ct_unreachable)

    page = client.get(f"/ui/soa/{soa_id}/study_timing")

    assert page.status_code == 200
    assert _selected(page.text, "type_submission_value") == [KEEP_CURRENT]
