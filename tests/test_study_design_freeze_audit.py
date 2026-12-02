"""Study-level design fields are frozen, rolled back, diffed and audited.

The intervention model and the population's planned sex and age live
on the ``soa`` row (one study design per SoA). Freezes captured only
name/study_id/label/description from that row, so a rollback kept the
current design fields and a freeze diff could not show them; and no
write to them left an audit row.
"""

import json

import pytest
from fastapi.testclient import TestClient

from soa_builder.web import utils
from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.routers._freeze_helpers import _diff_freezes, _rollback_freeze

client = TestClient(app)


def _term(codelist: str, code: str, value: str) -> dict:
    return {"codelist_code": codelist, "code": code, "submission_value": value}


@pytest.fixture(autouse=True)
def sdtm_ct(monkeypatch):
    payload = {
        "slug": "sdtmct-2026-09-25",
        "rows": [
            _term("C99076", "C82639", "PARALLEL"),
            _term("C99076", "C82637", "CROSSOVER"),
            _term("C66732", "C16576", "F"),
            _term("C66732", "C20197", "M"),
            _term("C66781", "C29848", "YEARS"),
            _term("C66797", "C25532", "INCLUSION"),
        ],
    }
    monkeypatch.setattr(utils, "get_sdtm_ct_rows", lambda *a, **k: payload)


def _new_soa(name: str) -> int:
    return client.post("/soa", json={"name": name}).json()["id"]


def _freeze(soa_id: int, label: str) -> int:
    client.post(f"/ui/soa/{soa_id}/freeze", data={"version_label": label})
    conn = _connect()
    try:
        return conn.execute(
            "SELECT id FROM soa_freeze WHERE soa_id=? ORDER BY id DESC", (soa_id,)
        ).fetchone()[0]
    finally:
        conn.close()


def _design_row(soa_id: int) -> dict:
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT intervention_model_code, planned_sex, planned_age_min,"
            " planned_age_max, planned_age_unit_code FROM soa WHERE id=?",
            (soa_id,),
        ).fetchone()
    finally:
        conn.close()
    model, sex, low, high, unit = row
    return {
        "model": model,
        "sex": [s["code"] for s in json.loads(sex)] if sex else None,
        "age": (low, high, unit),
    }


def _set_design(soa_id: int, model: str, sex: list, low: float, high: float):
    for url, body in (
        (f"/soa/{soa_id}/intervention_model", {"code": model}),
        (f"/soa/{soa_id}/population/planned_sex", {"codes": sex}),
        (
            f"/soa/{soa_id}/population/planned_age",
            {"min_value": low, "max_value": high, "unit_code": "C29848"},
        ),
    ):
        resp = client.put(url, json=body)
        assert resp.status_code == 200, resp.text


def test_rollback_restores_study_design_fields():
    soa_id = _new_soa("Design rollback")
    _set_design(soa_id, "C82639", ["C16576", "C20197"], 18, 65)
    frozen = _design_row(soa_id)
    freeze_id = _freeze(soa_id, "v1")

    _set_design(soa_id, "C82637", ["C16576"], 21, 50)
    assert _design_row(soa_id) != frozen

    _rollback_freeze(soa_id, freeze_id)

    assert _design_row(soa_id) == frozen


def test_rollback_restores_cleared_fields_too():
    soa_id = _new_soa("Design rollback to empty")
    freeze_id = _freeze(soa_id, "v1")
    _set_design(soa_id, "C82639", ["C16576"], 18, 65)

    _rollback_freeze(soa_id, freeze_id)

    assert _design_row(soa_id) == {
        "model": None,
        "sex": None,
        "age": (None, None, None),
    }


def test_rollback_of_older_freeze_keeps_design_fields():
    """A freeze taken before this change has no study_design key; its
    rollback leaves the live design fields alone."""
    soa_id = _new_soa("Design old freeze")
    freeze_id = _freeze(soa_id, "v1")
    conn = _connect()
    try:
        (raw,) = conn.execute(
            "SELECT snapshot_json FROM soa_freeze WHERE id=?", (freeze_id,)
        ).fetchone()
        snap = json.loads(raw)
        snap.pop("study_design", None)
        conn.execute(
            "UPDATE soa_freeze SET snapshot_json=? WHERE id=?",
            (json.dumps(snap), freeze_id),
        )
        conn.commit()
    finally:
        conn.close()
    _set_design(soa_id, "C82639", ["C16576"], 18, 65)
    live = _design_row(soa_id)

    _rollback_freeze(soa_id, freeze_id)

    assert _design_row(soa_id) == live


def test_freeze_diff_shows_study_design_changes():
    soa_id = _new_soa("Design diff")
    _set_design(soa_id, "C82639", ["C16576"], 18, 65)
    left = _freeze(soa_id, "v1")
    client.put(f"/soa/{soa_id}/intervention_model", json={"code": "C82637"})
    right = _freeze(soa_id, "v2")

    diff = _diff_freezes(soa_id, left, right)

    (change,) = diff["entities"]["study_design"]["changed"]
    assert change["changes"]["intervention_model_code"] == {
        "old": "C82639",
        "new": "C82637",
    }
    assert "planned_age_min" not in change["changes"]


def test_study_design_writes_are_audited():
    soa_id = _new_soa("Design audit")
    _set_design(soa_id, "C82639", ["C16576"], 18, 65)
    client.delete(f"/soa/{soa_id}/intervention_model")
    client.delete(f"/soa/{soa_id}/population/planned_sex")
    client.delete(f"/soa/{soa_id}/population/planned_age")

    conn = _connect()
    try:
        rows = conn.execute(
            "SELECT action, before_json, after_json FROM study_design_audit"
            " WHERE soa_id=? ORDER BY id",
            (soa_id,),
        ).fetchall()
    finally:
        conn.close()

    assert [r[0] for r in rows] == ["update"] * 6
    first_before, first_after = json.loads(rows[0][1]), json.loads(rows[0][2])
    assert first_before["intervention_model_code"] is None
    assert first_after["intervention_model_code"] == "C82639"
    last_before, last_after = json.loads(rows[-1][1]), json.loads(rows[-1][2])
    assert last_before["planned_age_min"] == 18
    assert last_after["planned_age_min"] is None


def _drop_snapshot_keys(freeze_id: int, *keys: str) -> None:
    """Make a freeze look like one taken before keys were captured."""
    conn = _connect()
    try:
        (raw,) = conn.execute(
            "SELECT snapshot_json FROM soa_freeze WHERE id=?", (freeze_id,)
        ).fetchone()
        snap = json.loads(raw)
        for key in keys:
            snap.pop(key, None)
        conn.execute(
            "UPDATE soa_freeze SET snapshot_json=? WHERE id=?",
            (json.dumps(snap), freeze_id),
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("older_side", ["left", "right"])
def test_diff_with_older_freeze_reports_no_phantom_changes(older_side):
    """A freeze taken before a section was captured has no key for it.
    The diff must call that section unavailable, not list everything
    on the other side as added or removed."""
    soa_id = _new_soa(f"Design diff old {older_side}")
    _set_design(soa_id, "C82639", ["C16576"], 18, 65)
    resp = client.post(
        f"/soa/{soa_id}/eligibility_criteria",
        json={
            "name": "INCL01",
            "identifier": "I1",
            "category_code": "C25532",
            "text": "Consent",
        },
    )
    assert resp.status_code == 201, resp.text
    left = _freeze(soa_id, "v1")
    right = _freeze(soa_id, "v2")
    older = left if older_side == "left" else right
    _drop_snapshot_keys(older, "study_design", "eligibility_criteria")

    diff = _diff_freezes(soa_id, left, right)

    for key in ("study_design", "eligibility_criteria"):
        section = diff["entities"][key]
        assert section["data_unavailable"] is True, key
        assert (section["added"], section["removed"], section["changed"]) == (
            [],
            [],
            [],
        ), key
