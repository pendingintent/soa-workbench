"""Adding or removing a concept on an activity is audited (#447).

Every route that adds or removes activity concepts writes one
activity_audit entry per kind of change, in the change's
transaction. Removing a concept also removes the activity's DSS and
CRF assignments for that code, and m0126 clears ones already left
behind.
"""

import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0126_remove_orphaned_concept_assignments import (
    m0126_remove_orphaned_concept_assignments,
)

client = TestClient(app)

CATEGORY = "Vital Signs"
CATEGORY_CONCEPTS = [
    {"code": "C25298", "title": "Systolic Blood Pressure"},
    {"code": "C25299", "title": "Diastolic Blood Pressure"},
]

_created_soas: list = []


@pytest.fixture(autouse=True)
def _offline_and_clean(monkeypatch):
    """No network, and drop the studies a test made afterwards, so
    the test DB's global concept counts stay stable."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])
    monkeypatch.setattr(
        concepts,
        "fetch_biomedical_concepts_by_category",
        lambda name, force=False: CATEGORY_CONCEPTS if name == CATEGORY else [],
    )
    for name in (
        "_enrich_biomedical_concept_bg",
        "_enrich_code_bg",
        "_populate_biomedical_concept_properties_bg",
    ):
        monkeypatch.setattr(concepts, name, lambda *a, **k: None)
    yield
    from soa_builder.web.routers.soa_ui.editor import _soa_scoped_tables

    conn = _connect()
    try:
        cur = conn.cursor()
        tables = _soa_scoped_tables(cur)
        for soa_id in _created_soas:
            for table in tables:
                cur.execute(f"DELETE FROM {table} WHERE soa_id=?", (soa_id,))
            cur.execute("DELETE FROM soa WHERE id=?", (soa_id,))
        conn.commit()
    finally:
        conn.close()
    _created_soas.clear()


def _exec(sql: str, args=()) -> None:
    conn = _connect()
    try:
        conn.execute(sql, args)
        conn.commit()
    finally:
        conn.close()


def _query(sql: str, args=()) -> list:
    conn = _connect()
    try:
        return conn.execute(sql, args).fetchall()
    finally:
        conn.close()


def _new_activity() -> tuple:
    r = client.post(
        "/soa",
        json={"name": "Concept audit", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"},
    )
    assert r.status_code == 200, r.text
    soa_id = r.json()["id"]
    _created_soas.append(soa_id)
    r = client.post(f"/soa/{soa_id}/activities", json={"name": "Vitals"})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    return soa_id, activity_id, activity_uid


def _entries(soa_id: int, activity_id: int) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM activity_audit"
        " WHERE soa_id=? AND activity_id=? AND action IN"
        " ('add_concepts', 'remove_concepts') ORDER BY id",
        (soa_id, activity_id),
    )
    return [
        (
            action,
            json.loads(before) if before else None,
            json.loads(after) if after else None,
        )
        for action, before, after in rows
    ]


def _codes(entry_part: dict) -> list:
    return sorted(c["code"] for c in entry_part["concepts"])


def _activity_codes(soa_id: int, activity_id: int) -> list:
    return sorted(
        code
        for (code,) in _query(
            "SELECT concept_code FROM activity_concept"
            " WHERE soa_id=? AND activity_id=?",
            (soa_id, activity_id),
        )
    )


def _set(soa_id: int, activity_id: int, codes: list):
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concepts", json=codes)
    assert r.status_code == 200, r.text


def _ui_add(soa_id: int, activity_id: int, code: str):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concepts/add",
        data={"concept_code": code},
    )
    assert r.status_code == 200, r.text


def _ui_remove(soa_id: int, activity_id: int, code: str):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concepts/remove",
        data={"concept_code": code},
    )
    assert r.status_code == 200, r.text


def _assign_dss_crf(soa_id: int, activity_id: int, code: str) -> None:
    _exec(
        "INSERT INTO activity_concept_dss (soa_id, activity_id, concept_code,"
        " dss_title, dss_href, dss_domain) VALUES (?,?,?,?,?,?)",
        (soa_id, activity_id, code, f"DSS {code}", f"/dss/{code}", "VS"),
    )
    _exec(
        "INSERT INTO activity_concept_crf (soa_id, activity_id, concept_code,"
        " crf_title, crf_href) VALUES (?,?,?,?,?)",
        (soa_id, activity_id, code, f"CRF {code}", f"/crf/{code}"),
    )


def _assignments(soa_id: int, activity_id: int, code: str) -> tuple:
    args = (soa_id, activity_id, code)
    where = " WHERE soa_id=? AND activity_id=? AND concept_code=?"
    dss = _query("SELECT COUNT(*) FROM activity_concept_dss" + where, args)
    crf = _query("SELECT COUNT(*) FROM activity_concept_crf" + where, args)
    return dss[0][0], crf[0][0]


# --- one entry per change, listing what changed ---------------------


def test_api_set_records_added_and_removed_codes():
    soa_id, activity_id, activity_uid = _new_activity()
    _set(soa_id, activity_id, ["C1", "C2"])
    _set(soa_id, activity_id, ["C2", "C3"])

    entries = _entries(soa_id, activity_id)
    assert [e[0] for e in entries] == [
        "add_concepts",
        "remove_concepts",
        "add_concepts",
    ]
    _, before, after = entries[0]
    assert before is None
    assert after["activity_uid"] == activity_uid
    assert after["source"] == "manual"
    assert _codes(after) == ["C1", "C2"]
    assert all(c["concept_uid"] for c in after["concepts"])
    _, before, after = entries[1]
    assert after is None
    assert _codes(before) == ["C1"]
    _, before, after = entries[2]
    assert _codes(after) == ["C3"]


def test_ui_set_records_changes():
    soa_id, activity_id, _ = _new_activity()
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concepts",
        data={"concept_codes": ["C1", "C2"]},
    )
    assert r.status_code == 200, r.text
    entries = _entries(soa_id, activity_id)
    assert [e[0] for e in entries] == ["add_concepts"]
    assert _codes(entries[0][2]) == ["C1", "C2"]


def test_ui_add_and_remove_record_one_entry_each():
    soa_id, activity_id, activity_uid = _new_activity()
    _ui_add(soa_id, activity_id, "C1")
    _ui_remove(soa_id, activity_id, "C1")

    entries = _entries(soa_id, activity_id)
    assert [e[0] for e in entries] == ["add_concepts", "remove_concepts"]
    assert entries[0][2]["source"] == "manual"
    assert _codes(entries[0][2]) == ["C1"]
    before = entries[1][1]
    assert before["activity_uid"] == activity_uid
    assert _codes(before) == ["C1"]
    assert _activity_codes(soa_id, activity_id) == []


def test_category_add_and_remove_record_source():
    soa_id, activity_id, _ = _new_activity()
    base = f"/ui/soa/{soa_id}/activity/{activity_id}/bc-categories"
    r = client.post(f"{base}/add", data={"category_name": CATEGORY})
    assert r.status_code == 200, r.text
    r = client.post(f"{base}/remove", data={"category_name": CATEGORY})
    assert r.status_code == 200, r.text

    entries = _entries(soa_id, activity_id)
    assert [e[0] for e in entries] == ["add_concepts", "remove_concepts"]
    after = entries[0][2]
    assert after["source"] == f"category: {CATEGORY}"
    assert _codes(after) == ["C25298", "C25299"]
    before = entries[1][1]
    assert _codes(before) == ["C25298", "C25299"]
    assert {c["bc_category_name"] for c in before["concepts"]} == {CATEGORY}


# --- nothing recorded when nothing changed --------------------------


def test_no_entry_when_nothing_changed():
    soa_id, activity_id, _ = _new_activity()
    _set(soa_id, activity_id, ["C1"])
    _set(soa_id, activity_id, ["C1"])
    _ui_add(soa_id, activity_id, "C1")
    _ui_remove(soa_id, activity_id, "C9")
    base = f"/ui/soa/{soa_id}/activity/{activity_id}/bc-categories"
    client.post(f"{base}/remove", data={"category_name": CATEGORY})

    assert [e[0] for e in _entries(soa_id, activity_id)] == ["add_concepts"]


# --- group-added concepts --------------------------------------------


def test_removing_group_concept_records_group_uid():
    soa_id, activity_id, _ = _new_activity()
    _ui_add(soa_id, activity_id, "C1")
    _exec(
        "UPDATE activity_concept SET concept_group_uid='ConceptGroup_7'"
        " WHERE soa_id=? AND activity_id=? AND concept_code='C1'",
        (soa_id, activity_id),
    )
    _ui_remove(soa_id, activity_id, "C1")

    _, before, _ = _entries(soa_id, activity_id)[-1]
    (concept,) = before["concepts"]
    assert concept["concept_group_uid"] == "ConceptGroup_7"


# --- DSS and CRF assignments ------------------------------------------


@pytest.mark.parametrize("route", ["api_set", "ui_remove", "category"])
def test_removal_deletes_and_records_dss_crf(route):
    soa_id, activity_id, _ = _new_activity()
    if route == "category":
        client.post(
            f"/ui/soa/{soa_id}/activity/{activity_id}/bc-categories/add",
            data={"category_name": CATEGORY},
        )
        code = "C25298"
    else:
        _set(soa_id, activity_id, ["C1", "C2"])
        code = "C1"
    _assign_dss_crf(soa_id, activity_id, code)

    if route == "api_set":
        _set(soa_id, activity_id, ["C2"])
    elif route == "ui_remove":
        _ui_remove(soa_id, activity_id, code)
    else:
        client.post(
            f"/ui/soa/{soa_id}/activity/{activity_id}/bc-categories/remove",
            data={"category_name": CATEGORY},
        )

    assert _assignments(soa_id, activity_id, code) == (0, 0)
    _, before, _ = _entries(soa_id, activity_id)[-1]
    assert [(d["code"], d["dss_title"]) for d in before["dss"]] == [
        (code, f"DSS {code}")
    ]
    assert [(c["code"], c["crf_title"]) for c in before["crf"]] == [
        (code, f"CRF {code}")
    ]


def test_readding_concept_does_not_bring_back_assignments():
    soa_id, activity_id, _ = _new_activity()
    _ui_add(soa_id, activity_id, "C1")
    _assign_dss_crf(soa_id, activity_id, "C1")
    _ui_remove(soa_id, activity_id, "C1")
    _ui_add(soa_id, activity_id, "C1")
    assert _assignments(soa_id, activity_id, "C1") == (0, 0)


def test_removal_keeps_other_codes_assignments():
    soa_id, activity_id, _ = _new_activity()
    _set(soa_id, activity_id, ["C1", "C2"])
    _assign_dss_crf(soa_id, activity_id, "C1")
    _assign_dss_crf(soa_id, activity_id, "C2")
    _ui_remove(soa_id, activity_id, "C1")
    assert _assignments(soa_id, activity_id, "C2") == (1, 1)


# --- a failed change rolls back with its audit ----------------------


def test_failed_set_rolls_back_removal_and_audit(monkeypatch):
    from soa_builder.web.services import concepts

    soa_id, activity_id, _ = _new_activity()
    _set(soa_id, activity_id, ["C1"])
    _assign_dss_crf(soa_id, activity_id, "C1")

    def _boom(*args, **kwargs):
        raise sqlite3.OperationalError("boom")

    monkeypatch.setattr(concepts, "_upsert_biomedical_concept", _boom)
    failing = TestClient(app, raise_server_exceptions=False)
    r = failing.post(f"/soa/{soa_id}/activities/{activity_id}/concepts", json=["C2"])
    assert r.status_code == 500

    assert _activity_codes(soa_id, activity_id) == ["C1"]
    assert _assignments(soa_id, activity_id, "C1") == (1, 1)
    assert [e[0] for e in _entries(soa_id, activity_id)] == ["add_concepts"]


# --- migration ------------------------------------------------------


def test_migration_removes_stray_assignments_only():
    soa_id, activity_id, _ = _new_activity()
    _ui_add(soa_id, activity_id, "C1")
    _assign_dss_crf(soa_id, activity_id, "C1")
    _assign_dss_crf(soa_id, activity_id, "C9")

    m0126_remove_orphaned_concept_assignments()
    assert _assignments(soa_id, activity_id, "C1") == (1, 1)
    assert _assignments(soa_id, activity_id, "C9") == (0, 0)

    m0126_remove_orphaned_concept_assignments()
    assert _assignments(soa_id, activity_id, "C1") == (1, 1)
