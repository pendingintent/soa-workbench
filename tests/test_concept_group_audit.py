"""Concept group changes are audited (issue #441).

Groups are shared across the workbench, but changing one changes
study data. Each change is recorded twice over:

- concept_group_audit (workbench-level, no soa_id) records what
  happened to the group itself;
- each affected study records what changed in it: activity_audit
  (add_concept_group / remove_concept_group, one entry per activity)
  and biomedical_concept_surrogate_audit (group membership).

The delete form also warns which studies a delete will change.
"""

import html
import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0124_concept_group_audit import (
    m0124_concept_group_audit,
)

client = TestClient(app)

CODE = "C441"


@pytest.fixture(autouse=True)
def _offline_concepts(monkeypatch):
    """Group routes look concepts up in the CDISC Library; no network."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])
    for name in (
        "_enrich_biomedical_concept_bg",
        "_enrich_code_bg",
        "_populate_biomedical_concept_properties_bg",
    ):
        monkeypatch.setattr(concepts, name, lambda *args, **kwargs: None)


_created_soas: list = []


@pytest.fixture(autouse=True)
def _delete_created_studies():
    """Drop the studies a test made, with their concepts.

    Other tests count the biomedical concepts in the whole test DB
    (e.g. the properties backfill), so none may be left behind.
    """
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


def _unique(label: str) -> str:
    return f"{label} {uuid.uuid4().hex[:8]}"


def _new_soa(name: str = "Audited") -> int:
    r = client.post(
        "/soa", json={"name": name, "study_id": f"TEST-{uuid.uuid4().hex[:12]}"}
    )
    assert r.status_code == 200, r.text
    _created_soas.append(r.json()["id"])
    return r.json()["id"]


def _new_activity(soa_id: int, name: str) -> tuple:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": name})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    return activity_id, activity_uid


def _new_group(name: str) -> tuple:
    r = client.post("/concept-groups", json={"name": name})
    assert r.status_code == 200, r.text
    group_id, uid = r.json()["id"], r.json()["concept_group_uid"]
    _exec(
        "INSERT INTO concept_group_concept"
        " (concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
        (uid, CODE, f"Concept {CODE}"),
    )
    return group_id, uid


def _new_surrogate(soa_id: int, group_uid=None) -> tuple:
    surrogate_uid = f"BCS_{uuid.uuid4().hex[:8]}"
    _exec(
        "INSERT INTO biomedical_concept_surrogate (soa_id, surrogate_uid,"
        " name, concept_group_uid) VALUES (?,?,?,?)",
        (soa_id, surrogate_uid, "Surrogate", group_uid),
    )
    ((surrogate_id,),) = _query(
        "SELECT id FROM biomedical_concept_surrogate WHERE soa_id=?"
        " AND surrogate_uid=?",
        (soa_id, surrogate_uid),
    )
    return surrogate_id, surrogate_uid


def _assign(soa_id: int, activity_id: int, group_id: int) -> None:
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}")
    assert r.status_code == 200, r.text


def _group_audit(group_uid: str) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM concept_group_audit"
        " WHERE concept_group_uid=? ORDER BY id",
        (group_uid,),
    )
    return [
        (action, json.loads(b) if b else None, json.loads(a) if a else None)
        for action, b, a in rows
    ]


def _activity_audit(soa_id: int, activity_id: int) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM activity_audit"
        " WHERE soa_id=? AND activity_id=? AND action LIKE '%concept_group'"
        " ORDER BY id",
        (soa_id, activity_id),
    )
    return [
        (action, json.loads(b) if b else None, json.loads(a) if a else None)
        for action, b, a in rows
    ]


def _surrogate_audit(soa_id: int, surrogate_id: int) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM"
        " biomedical_concept_surrogate_audit WHERE soa_id=? AND surrogate_id=?"
        " ORDER BY id",
        (soa_id, surrogate_id),
    )
    return [(action, json.loads(b), json.loads(a)) for action, b, a in rows]


def _delete_api(group_id: int) -> None:
    r = client.delete(f"/concept-groups/{group_id}")
    assert r.status_code == 200, r.text


def _delete_ui(group_id: int) -> None:
    r = client.post(f"/ui/concept-groups/{group_id}/delete", follow_redirects=False)
    assert r.status_code == 303, r.text


@pytest.mark.parametrize("delete", [_delete_api, _delete_ui], ids=["api", "ui"])
def test_delete_is_audited_in_every_study_it_changes(delete):
    name = _unique("Shared")
    group_id, uid = _new_group(name)
    soa_a, soa_b = _new_soa(), _new_soa()
    surrogate_id, surrogate_uid = _new_surrogate(soa_a, uid)
    a1, _ = _new_activity(soa_a, "A1")
    a2, _ = _new_activity(soa_a, "A2")
    b1, _ = _new_activity(soa_b, "B1")
    for soa_id, activity_id in ((soa_a, a1), (soa_a, a2), (soa_b, b1)):
        _assign(soa_id, activity_id, group_id)

    delete(group_id)

    removed = {
        "concept_group_uid": uid,
        "name": name,
        "concept_codes": [CODE],
        "surrogate_uids": [surrogate_uid],
        "reason": "concept group deleted",
        "dss": [],
        "crf": [],
    }
    assert _activity_audit(soa_a, a1)[-1] == ("remove_concept_group", removed, None)
    assert _activity_audit(soa_a, a2)[-1] == ("remove_concept_group", removed, None)
    assert _activity_audit(soa_b, b1)[-1] == (
        "remove_concept_group",
        {**removed, "surrogate_uids": []},
        None,
    )
    ((action, before, after),) = _surrogate_audit(soa_a, surrogate_id)
    assert action == "update"
    assert before["concept_group_uid"] == uid
    assert after["concept_group_uid"] is None
    action, before, after = _group_audit(uid)[-1]
    assert action == "delete"
    assert after is None
    assert before["name"] == name
    assert before["concepts"] == [CODE]
    assert before["affected_soa_ids"] == sorted([soa_a, soa_b])


def test_group_changes_through_the_api_are_audited():
    name = _unique("Api")
    r = client.post("/concept-groups", json={"name": name, "label": "L"})
    group_id, uid = r.json()["id"], r.json()["concept_group_uid"]
    client.patch(f"/concept-groups/{group_id}", json={"label": "L2"})
    client.post(f"/concept-groups/{group_id}/concepts", json={"concept_codes": [CODE]})
    client.delete(f"/concept-groups/{group_id}/concepts/{CODE}")
    client.delete(f"/concept-groups/{group_id}")

    audit = _group_audit(uid)
    assert [a for a, _, _ in audit] == [
        "create",
        "update",
        "add_concepts",
        "remove_concepts",
        "delete",
    ]
    assert audit[0][1] is None and audit[0][2]["label"] == "L"
    assert (audit[1][1]["label"], audit[1][2]["label"]) == ("L", "L2")
    assert (audit[2][1]["concepts"], audit[2][2]["concepts"]) == ([], [CODE])
    assert (audit[3][1]["concepts"], audit[3][2]["concepts"]) == ([CODE], [])


def test_group_changes_through_the_ui_are_audited():
    source_id, _ = _new_group(_unique("Source"))
    name = _unique("Ui")
    client.post(
        "/ui/concept-groups/create",
        data={"name": name, "copy_from_group_id": str(source_id)},
        follow_redirects=False,
    )
    ((group_id, uid),) = _query(
        "SELECT id, concept_group_uid FROM concept_group WHERE name=?", (name,)
    )
    client.post(
        f"/ui/concept-groups/{group_id}/update",
        data={"name": name, "label": "New"},
        follow_redirects=False,
    )
    client.post(
        f"/ui/concept-groups/{group_id}/concepts/remove",
        data={"concept_code": CODE},
        follow_redirects=False,
    )
    client.post(
        f"/ui/concept-groups/{group_id}/concepts/add",
        data={"concept_code": CODE},
        follow_redirects=False,
    )
    client.post(f"/ui/concept-groups/{group_id}/delete", follow_redirects=False)

    audit = _group_audit(uid)
    assert [a for a, _, _ in audit] == [
        "create",
        "update",
        "remove_concepts",
        "add_concepts",
        "delete",
    ]
    # The create records the concepts copied from the source group.
    assert audit[0][2]["concepts"] == [CODE]


def test_no_change_records_nothing():
    group_id, uid = _new_group(_unique("Same"))
    before = len(_group_audit(uid))
    client.post(f"/concept-groups/{group_id}/concepts", json={"concept_codes": [CODE]})
    assert len(_group_audit(uid)) == before


def test_surrogate_membership_is_audited_in_both_places():
    group_id, uid = _new_group(_unique("Members"))
    soa_id = _new_soa()
    surrogate_id, surrogate_uid = _new_surrogate(soa_id)

    client.post(
        f"/ui/concept-groups/{group_id}/surrogates/add",
        data={"surrogate_id": surrogate_id},
        follow_redirects=False,
    )
    client.post(
        f"/ui/concept-groups/{group_id}/surrogates/remove",
        data={"surrogate_id": surrogate_id},
        follow_redirects=False,
    )

    member = {"soa_id": soa_id, "surrogate_uid": surrogate_uid}
    audit = _group_audit(uid)
    assert [(a, b["surrogates"], c["surrogates"]) for a, b, c in audit[-2:]] == [
        ("add_surrogate", [], [member]),
        ("remove_surrogate", [member], []),
    ]
    assert [
        (a, b["concept_group_uid"], c["concept_group_uid"])
        for a, b, c in _surrogate_audit(soa_id, surrogate_id)
    ] == [("update", None, uid), ("update", uid, None)]


def test_removing_a_surrogate_only_works_through_its_own_group():
    group_id, uid = _new_group(_unique("Owner"))
    other_id, _ = _new_group(_unique("Other"))
    soa_id = _new_soa()
    surrogate_id, _ = _new_surrogate(soa_id, uid)

    client.post(
        f"/ui/concept-groups/{other_id}/surrogates/remove",
        data={"surrogate_id": surrogate_id},
        follow_redirects=False,
    )

    assert _query(
        "SELECT concept_group_uid FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate_id,),
    ) == [(uid,)]
    assert _surrogate_audit(soa_id, surrogate_id) == []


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


def _assign_api(soa_id, activity_id, group_id, uid):
    _assign(soa_id, activity_id, group_id)


def _assign_ui(soa_id, activity_id, group_id, uid):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/add",
        data={"concept_group_uid": uid},
    )
    assert r.status_code == 200, r.text


@pytest.mark.parametrize(
    "assign, unassign",
    [(_assign_api, _unassign_api), (_assign_ui, _unassign_ui)],
    ids=["api", "ui"],
)
def test_assigning_and_removing_a_group_is_audited(assign, unassign):
    name = _unique("Assigned")
    group_id, uid = _new_group(name)
    soa_id = _new_soa()
    _, surrogate_uid = _new_surrogate(soa_id, uid)
    activity_id, activity_uid = _new_activity(soa_id, "Act")

    assign(soa_id, activity_id, group_id, uid)
    unassign(soa_id, activity_id, group_id, uid)

    change = {
        "concept_group_uid": uid,
        "name": name,
        "concept_codes": [CODE],
        "surrogate_uids": [surrogate_uid],
    }
    assert _activity_audit(soa_id, activity_id) == [
        ("add_concept_group", None, change),
        ("remove_concept_group", {**change, "dss": [], "crf": []}, None),
    ]
    # Removing the group also removes the surrogates it added.
    assert (
        _query(
            "SELECT COUNT(*) FROM activity_surrogate WHERE soa_id=? AND activity_uid=?",
            (soa_id, activity_uid),
        )[0][0]
        == 0
    )


def test_failed_delete_leaves_no_audit_rows(monkeypatch):
    from soa_builder.web.services import concepts

    group_id, uid = _new_group(_unique("Rollback"))
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id, "Act")
    _assign(soa_id, activity_id, group_id)
    audited = len(_group_audit(uid))

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(concepts, "_delete_activity_concepts", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    assert failing.delete(f"/concept-groups/{group_id}").status_code == 500

    assert _query("SELECT 1 FROM concept_group WHERE id=?", (group_id,)) == [(1,)]
    assert len(_group_audit(uid)) == audited
    assert [a for a, _, _ in _activity_audit(soa_id, activity_id)] == [
        "add_concept_group"
    ]


def test_group_audit_survives_study_delete():
    from soa_builder.web.routers.soa_ui.editor import _soa_scoped_tables

    conn = _connect()
    try:
        assert "concept_group_audit" not in _soa_scoped_tables(conn.cursor())
    finally:
        conn.close()


def test_audit_endpoint_returns_the_groups_history():
    group_id, uid = _new_group(_unique("History"))
    client.patch(f"/concept-groups/{group_id}", json={"label": "X"})
    client.delete(f"/concept-groups/{group_id}")

    r = client.get(f"/concept-groups/{group_id}/audit")
    assert r.status_code == 200, r.text
    assert [e["action"] for e in r.json()] == ["delete", "update", "create"]
    assert all(e["concept_group_uid"] == uid for e in r.json())


def test_delete_warning_names_the_studies_it_changes():
    group_id, uid = _new_group(_unique("Warned"))
    study_name = _unique("Warned study")
    soa_id = _new_soa(study_name)
    _new_surrogate(soa_id, uid)
    for label in ("One", "Two"):
        activity_id, _ = _new_activity(soa_id, label)
        _assign(soa_id, activity_id, group_id)

    page = html.unescape(client.get("/ui/concept-groups").text)

    assert (
        "It is used by 2 activities in 1 study"
        f" ({study_name}) and has 1 surrogate as a member. Deleting it"
        " removes its concepts and surrogates from those activities and"
        " takes its surrogates out of the group. This cannot be undone." in page
    )


def test_delete_warning_only_names_what_changes():
    group_id, _ = _new_group(_unique("No members"))
    soa_id = _new_soa(_unique("Plain study"))
    activity_id, _ = _new_activity(soa_id, "Only")
    _assign(soa_id, activity_id, group_id)

    page = html.unescape(client.get("/ui/concept-groups").text)

    assert (
        "Deleting it removes its concepts and surrogates from that activity."
        " This cannot be undone." in page
    )


def test_delete_warning_for_an_unused_group():
    name = _unique("Unused")
    _new_group(name)

    page = html.unescape(client.get("/ui/concept-groups").text)

    assert f"Delete group '{name}'? No study uses it." in page


def test_migration_is_idempotent():
    m0124_concept_group_audit()
    m0124_concept_group_audit()

    columns = {row[1] for row in _query("PRAGMA table_info(concept_group_audit)")}
    assert columns == {
        "id",
        "concept_group_id",
        "concept_group_uid",
        "action",
        "before_json",
        "after_json",
        "performed_at",
    }


def _assign_dss(soa_id: int, activity_id: int, code: str = CODE) -> None:
    _exec(
        "INSERT INTO activity_concept_dss (soa_id, activity_id, concept_code,"
        " dss_title, dss_href, dss_domain) VALUES (?,?,?,?,?,?)",
        (soa_id, activity_id, code, f"DSS {code}", f"/dss/{code}", "LB"),
    )


def _assign_crf(soa_id: int, activity_id: int, code: str = CODE) -> None:
    _exec(
        "INSERT INTO activity_concept_crf (soa_id, activity_id, concept_code,"
        " crf_title, crf_href) VALUES (?,?,?,?,?)",
        (soa_id, activity_id, code, f"CRF {code}", f"/crf/{code}"),
    )


def _warning_page() -> str:
    return html.unescape(client.get("/ui/concept-groups").text)


def test_delete_warning_counts_dss_and_crf_assignments():
    """The delete removes the activities' DSS and CRF assignments for
    the group's concepts (#449), so the warning says how many (#457)."""
    name = _unique("Assigned")
    group_id, uid = _new_group(name)
    study_name = _unique("Assigned study")
    soa_id = _new_soa(study_name)
    _new_surrogate(soa_id, uid)
    one, _ = _new_activity(soa_id, "One")
    two, _ = _new_activity(soa_id, "Two")
    for activity_id in (one, two):
        _assign(soa_id, activity_id, group_id)
        _assign_dss(soa_id, activity_id)
    _assign_crf(soa_id, one)

    assert (
        f"Delete group '{name}'? It is used by 2 activities in 1 study"
        f" ({study_name}) and has 1 surrogate as a member. Deleting it"
        " removes its concepts and surrogates from those activities, along"
        " with 2 DSS assignments and 1 CRF assignment, and takes its"
        " surrogates out of the group. This cannot be undone." in _warning_page()
    )


def test_delete_warning_counts_only_the_kind_present():
    name = _unique("CRF only")
    group_id, _ = _new_group(name)
    study_name = _unique("CRF study")
    soa_id = _new_soa(study_name)
    activity_id, _ = _new_activity(soa_id, "Only")
    _assign(soa_id, activity_id, group_id)
    _assign_crf(soa_id, activity_id)

    assert (
        f"Delete group '{name}'? It is used by 1 activity in 1 study"
        f" ({study_name}). Deleting it removes its concepts and surrogates"
        " from that activity, along with 1 CRF assignment. This cannot be"
        " undone." in _warning_page()
    )


def test_delete_warning_count_matches_what_delete_removes():
    """The counts are the rows _delete_group takes: not assignments for
    codes outside the group, and across every study."""
    name = _unique("Matched")
    group_id, uid = _new_group(name)
    soa_a, soa_b = _new_soa(), _new_soa()
    a1, _ = _new_activity(soa_a, "A1")
    b1, _ = _new_activity(soa_b, "B1")
    for soa_id, activity_id in ((soa_a, a1), (soa_b, b1)):
        _assign(soa_id, activity_id, group_id)
        _assign_dss(soa_id, activity_id)
        _assign_crf(soa_id, activity_id)
    _assign_dss(soa_a, a1, "C457")
    _assign_crf(soa_a, a1, "C457")

    assert (
        f"Delete group '{name}'? It is used by 2 activities in 2 studies"
        in _warning_page()
    )
    assert (
        "removes its concepts and surrogates from those activities, along"
        " with 2 DSS assignments and 2 CRF assignments. This cannot be"
        " undone." in _warning_page()
    )

    _delete_ui(group_id)

    removals = [
        _activity_audit(soa_id, activity_id)[-1][1]
        for soa_id, activity_id in ((soa_a, a1), (soa_b, b1))
    ]
    assert sum(len(r["dss"]) for r in removals) == 2
    assert sum(len(r["crf"]) for r in removals) == 2
    assert _query(
        "SELECT concept_code FROM activity_concept_dss WHERE soa_id=?"
        " AND activity_id=?",
        (soa_a, a1),
    ) == [("C457",)]
