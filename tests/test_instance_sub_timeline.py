"""An instance can point at a sub timeline from the study timing page.

"Sub Timeline ID" is stored in instances.timeline_id and exported as
ScheduledActivityInstance.timelineId. It is separate from "Member of
Timeline", which is the timeline that contains the instance.
"""

import re

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from usdm.generate_scheduled_activity_instances import build_usdm_instances

client = TestClient(app)


@pytest.fixture
def study():
    """A study with a main timeline and a sub timeline."""
    soa_id = client.post("/soa", json={"name": "Sub timeline"}).json()["id"]
    uids = [
        client.post(
            f"/soa/{soa_id}/schedule_timelines",
            json={"name": name, "main_timeline": is_main},
        ).json()["schedule_timeline_uid"]
        for name, is_main in (("Main", True), ("Dosing Day", False))
    ]
    return soa_id, *uids


def _create_via_form(soa_id, **fields):
    resp = client.post(
        f"/ui/soa/{soa_id}/instances/create",
        data={"name": "Day 1", **fields},
        follow_redirects=False,
    )
    assert resp.status_code == 303, resp.text


def _stored(soa_id):
    conn = _connect()
    row = conn.execute(
        "SELECT id, member_of_timeline, timeline_id FROM instances WHERE soa_id=?",
        (soa_id,),
    ).fetchone()
    conn.close()
    return row


def _selects(html):
    return re.findall(r'<select name="timeline_id".*?</select>', html, re.S)


@pytest.mark.parametrize("page", ["study_timing", "instances"])
def test_page_offers_sub_timeline_after_member_of_timeline(study, page):
    soa_id, main_uid, sub_uid = study
    _create_via_form(soa_id, member_of_timeline=main_uid, timeline_id=sub_uid)

    html = client.get(f"/ui/soa/{soa_id}/{page}").text

    assert re.search(r"<th>Member of Timeline</th>\s*<th>Sub Timeline ID</th>", html)
    create_select, row_select = _selects(html)
    assert f'<option value="{sub_uid}">' in create_select
    selected = re.findall(r'value="([^"]*)" selected', row_select)
    assert selected == [sub_uid]


def test_create_form_stores_and_exports_sub_timeline(study):
    soa_id, main_uid, sub_uid = study
    _create_via_form(soa_id, member_of_timeline=main_uid, timeline_id=sub_uid)

    assert _stored(soa_id)[1:] == (main_uid, sub_uid)
    assert build_usdm_instances(soa_id)[0]["timelineId"] == sub_uid


def test_update_form_sets_and_clears_sub_timeline(study):
    soa_id, main_uid, sub_uid = study
    _create_via_form(soa_id, member_of_timeline=main_uid)
    instance_id, _, before = _stored(soa_id)
    assert before is None

    for sent, stored in ((sub_uid, sub_uid), ("", None)):
        client.post(
            f"/ui/soa/{soa_id}/instances/{instance_id}/update",
            data={"name": "Day 1", "timeline_id": sent},
            follow_redirects=False,
        )
        assert _stored(soa_id) == (instance_id, main_uid, stored)


def test_create_rejects_own_timeline_as_sub_timeline(study):
    soa_id, main_uid, _ = study
    resp = client.post(
        f"/soa/{soa_id}/instances",
        json={
            "name": "Day 1",
            "member_of_timeline": main_uid,
            "timeline_id": f" {main_uid} ",
        },
    )

    assert resp.status_code == 400
    assert "own timeline" in resp.json()["detail"]
    assert _stored(soa_id) is None


@pytest.mark.parametrize("field", ["timeline_id", "member_of_timeline"])
def test_update_rejects_own_timeline_as_sub_timeline(study, field):
    """Changing either field alone must not make the two equal."""
    soa_id, main_uid, sub_uid = study
    _create_via_form(soa_id, member_of_timeline=main_uid, timeline_id=sub_uid)
    before = _stored(soa_id)
    clash = main_uid if field == "timeline_id" else sub_uid

    resp = client.patch(f"/soa/{soa_id}/instances/{before[0]}", json={field: clash})

    assert resp.status_code == 400
    assert _stored(soa_id) == before
