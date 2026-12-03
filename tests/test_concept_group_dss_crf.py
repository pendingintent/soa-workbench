"""Concept group removals take the concepts' DSS and CRF with them (#449).

Removing a group from an activity, or deleting a group, removes the
concepts the group added. Their activity_concept_dss and
activity_concept_crf assignments now go too, and each activity's
remove_concept_group entry lists them. m0127 clears assignments these
paths left behind.
"""

import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0127_remove_orphaned_concept_assignments_again import (
    m0127_remove_orphaned_concept_assignments_again,
)

client = TestClient(app)

CODE = "C449"
KEPT = "C450"

_created_soas: list = []
_created_groups: list = []


@pytest.fixture(autouse=True)
def _offline_and_clean(monkeypatch):
    """No network, and drop the studies and groups a test made, so the
    test DB's global concept counts stay stable."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])
    for name in (
        "_enrich_biomedical_concept_bg",
        "_enrich_code_bg",
        "_populate_biomedical_concept_properties_bg",
    ):
        monkeypatch.setattr(concepts, name, lambda *args, **kwargs: None)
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
        for uid in _created_groups:
            cur.execute(
                "DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,)
            )
            cur.execute("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
        conn.commit()
    finally:
        conn.close()
    _created_soas.clear()
    _created_groups.clear()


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
        "/soa", json={"name": "Group DSS", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"}
    )
    assert r.status_code == 200, r.text
    soa_id = r.json()["id"]
    _created_soas.append(soa_id)
    r = client.post(f"/soa/{soa_id}/activities", json={"name": "Labs"})
    assert r.status_code == 200, r.text
    return soa_id, r.json()["activity_id"]


def _new_group() -> tuple:
    r = client.post("/concept-groups", json={"name": f"G {uuid.uuid4().hex[:8]}"})
    assert r.status_code == 200, r.text
    group_id, uid = r.json()["id"], r.json()["concept_group_uid"]
    _created_groups.append(uid)
    _exec(
        "INSERT INTO concept_group_concept"
        " (concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
        (uid, CODE, f"Concept {CODE}"),
    )
    return group_id, uid


def _assign(soa_id: int, activity_id: int, group_id: int) -> None:
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}")
    assert r.status_code == 200, r.text


def _assign_dss_crf(soa_id: int, activity_id: int, code: str) -> None:
    _exec(
        "INSERT INTO activity_concept_dss (soa_id, activity_id, concept_code,"
        " dss_title, dss_href, dss_domain) VALUES (?,?,?,?,?,?)",
        (soa_id, activity_id, code, f"DSS {code}", f"/dss/{code}", "LB"),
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


def _last_group_removal(soa_id: int, activity_id: int) -> dict:
    rows = _query(
        "SELECT before_json FROM activity_audit WHERE soa_id=? AND activity_id=?"
        " AND action='remove_concept_group' ORDER BY id",
        (soa_id, activity_id),
    )
    return json.loads(rows[-1][0])


def _listed(entry: dict) -> tuple:
    return (
        [(d["code"], d["dss_title"]) for d in entry["dss"]],
        [(c["code"], c["crf_title"]) for c in entry["crf"]],
    )


def _unassign_api(soa_id, activity_id, group_id, uid):
    r = client.delete(
        f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}"
    )
    assert r.status_code == 200, r.text


def _unassign_ui(soa_id, activity_id, group_id, uid):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/remove",
        data={"concept_group_uid": uid},
    )
    assert r.status_code == 200, r.text


def _delete_api(soa_id, activity_id, group_id, uid):
    r = client.delete(f"/concept-groups/{group_id}")
    assert r.status_code == 200, r.text


def _delete_ui(soa_id, activity_id, group_id, uid):
    r = client.post(f"/ui/concept-groups/{group_id}/delete", follow_redirects=False)
    assert r.status_code == 303, r.text


ALL_REMOVALS = [_unassign_api, _unassign_ui, _delete_api, _delete_ui]
REMOVAL_IDS = ["unassign-api", "unassign-ui", "delete-api", "delete-ui"]


@pytest.mark.parametrize("remove", ALL_REMOVALS, ids=REMOVAL_IDS)
def test_removal_deletes_and_lists_assignments(remove):
    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)

    remove(soa_id, activity_id, group_id, uid)

    assert _assignments(soa_id, activity_id, CODE) == (0, 0)
    assert _listed(_last_group_removal(soa_id, activity_id)) == (
        [(CODE, f"DSS {CODE}")],
        [(CODE, f"CRF {CODE}")],
    )


@pytest.mark.parametrize("remove", ALL_REMOVALS, ids=REMOVAL_IDS)
def test_removal_keeps_assignments_of_codes_the_activity_keeps(remove):
    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concepts/add",
        data={"concept_code": KEPT},
    )
    assert r.status_code == 200, r.text
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)
    _assign_dss_crf(soa_id, activity_id, KEPT)

    remove(soa_id, activity_id, group_id, uid)

    assert _assignments(soa_id, activity_id, KEPT) == (1, 1)
    assert [
        c
        for (c,) in _query(
            "SELECT concept_code FROM activity_concept WHERE soa_id=? AND activity_id=?",
            (soa_id, activity_id),
        )
    ] == [KEPT]


def test_delete_removes_assignments_in_every_study():
    group_id, uid = _new_group()
    soa_a, act_a = _new_activity()
    soa_b, act_b = _new_activity()
    for soa_id, activity_id in ((soa_a, act_a), (soa_b, act_b)):
        _assign(soa_id, activity_id, group_id)
        _assign_dss_crf(soa_id, activity_id, CODE)

    _delete_api(None, None, group_id, uid)

    for soa_id, activity_id in ((soa_a, act_a), (soa_b, act_b)):
        assert _assignments(soa_id, activity_id, CODE) == (0, 0)
        entry = _last_group_removal(soa_id, activity_id)
        assert entry["reason"] == "concept group deleted"
        assert _listed(entry) == ([(CODE, f"DSS {CODE}")], [(CODE, f"CRF {CODE}")])


def test_readding_group_does_not_bring_back_assignments():
    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)
    _unassign_api(soa_id, activity_id, group_id, uid)
    _assign(soa_id, activity_id, group_id)
    assert _assignments(soa_id, activity_id, CODE) == (0, 0)


def test_removal_without_assignments_lists_none():
    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _unassign_api(soa_id, activity_id, group_id, uid)
    entry = _last_group_removal(soa_id, activity_id)
    assert entry["dss"] == [] and entry["crf"] == []


def test_failed_delete_keeps_assignments(monkeypatch):
    from soa_builder.web.services import concepts

    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(concepts, "_delete_activity_concepts", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    assert failing.delete(f"/concept-groups/{group_id}").status_code == 500

    assert _assignments(soa_id, activity_id, CODE) == (1, 1)
    assert _query(
        "SELECT COUNT(*) FROM activity_concept WHERE soa_id=? AND activity_id=?",
        (soa_id, activity_id),
    ) == [(1,)]
    assert _query(
        "SELECT COUNT(*) FROM activity_audit WHERE soa_id=? AND activity_id=?"
        " AND action='remove_concept_group'",
        (soa_id, activity_id),
    ) == [(0,)]


def test_failed_unassign_keeps_assignments(monkeypatch):
    from soa_builder.web.services import concepts

    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(concepts, "_delete_activity_concepts", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    r = failing.delete(
        f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}"
    )
    assert r.status_code == 500
    assert _assignments(soa_id, activity_id, CODE) == (1, 1)


def test_migration_removes_stray_assignments_only():
    group_id, uid = _new_group()
    soa_id, activity_id = _new_activity()
    _assign(soa_id, activity_id, group_id)
    _assign_dss_crf(soa_id, activity_id, CODE)
    _assign_dss_crf(soa_id, activity_id, "C999")

    m0127_remove_orphaned_concept_assignments_again()
    assert _assignments(soa_id, activity_id, CODE) == (1, 1)
    assert _assignments(soa_id, activity_id, "C999") == (0, 0)

    m0127_remove_orphaned_concept_assignments_again()
    assert _assignments(soa_id, activity_id, CODE) == (1, 1)
