"""Linking a surrogate to an activity is audited (issue #443).

Since #442 a surrogate added or removed through a concept group is
recorded in activity_audit. A surrogate linked or unlinked directly
now is too (add_surrogate / remove_surrogate), and so is the removal
from each activity when a surrogate is deleted. Surrogate audit rows
are written in the change's transaction.
"""

import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.routers import bc_surrogates

client = TestClient(app)

_created_soas: list = []


@pytest.fixture(autouse=True)
def _offline_concepts(monkeypatch):
    """The UI routes render the concepts cell, which reads the CDISC
    Library; no network."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])


@pytest.fixture(autouse=True)
def _delete_created_studies():
    """Drop the studies a test made, so global counts stay stable."""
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


def _query(sql: str, args=()) -> list:
    conn = _connect()
    try:
        return conn.execute(sql, args).fetchall()
    finally:
        conn.close()


def _exec(sql: str, args=()) -> None:
    conn = _connect()
    try:
        conn.execute(sql, args)
        conn.commit()
    finally:
        conn.close()


def _new_soa() -> int:
    r = client.post(
        "/soa",
        json={"name": "Links", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"},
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


def _new_surrogate(name: str = "Pain score") -> tuple:
    r = client.post("/bc-surrogates", json={"name": name})
    assert r.status_code == 200, r.text
    return r.json()["id"], r.json()["surrogate_uid"]


def _link_audit(soa_id: int, activity_id: int) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM activity_audit"
        " WHERE soa_id=? AND activity_id=?"
        " AND action IN ('add_surrogate', 'remove_surrogate') ORDER BY id",
        (soa_id, activity_id),
    )
    return [
        (action, json.loads(b) if b else None, json.loads(a) if a else None)
        for action, b, a in rows
    ]


def _link_api(soa_id, activity_id, surrogate_id, surrogate_uid):
    r = client.post(
        f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}"
    )
    assert r.status_code == 200, r.text


def _unlink_api(soa_id, activity_id, surrogate_id, surrogate_uid):
    r = client.delete(
        f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}"
    )
    assert r.status_code == 200, r.text


def _link_ui(soa_id, activity_id, surrogate_id, surrogate_uid):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/bc-surrogates/add",
        data={"surrogate_uid": surrogate_uid},
    )
    assert r.status_code == 200, r.text


def _unlink_ui(soa_id, activity_id, surrogate_id, surrogate_uid):
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/bc-surrogates/remove",
        data={"surrogate_uid": surrogate_uid},
    )
    assert r.status_code == 200, r.text


PATHS = pytest.mark.parametrize(
    "link, unlink",
    [(_link_api, _unlink_api), (_link_ui, _unlink_ui)],
    ids=["api", "ui"],
)


@PATHS
def test_link_and_unlink_are_audited(link, unlink):
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id, "Assessment")
    surrogate_id, surrogate_uid = _new_surrogate()

    link(soa_id, activity_id, surrogate_id, surrogate_uid)
    unlink(soa_id, activity_id, surrogate_id, surrogate_uid)

    assert _link_audit(soa_id, activity_id) == [
        (
            "add_surrogate",
            None,
            {"surrogate_uid": surrogate_uid, "name": "Pain score"},
        ),
        (
            "remove_surrogate",
            {
                "surrogate_uid": surrogate_uid,
                "name": "Pain score",
                "concept_group_uid": None,
            },
            None,
        ),
    ]


@PATHS
def test_no_change_records_nothing(link, unlink):
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id, "Assessment")
    surrogate_id, surrogate_uid = _new_surrogate()

    unlink(soa_id, activity_id, surrogate_id, surrogate_uid)  # not linked
    link(soa_id, activity_id, surrogate_id, surrogate_uid)
    link(soa_id, activity_id, surrogate_id, surrogate_uid)  # already linked

    assert [a for a, _, _ in _link_audit(soa_id, activity_id)] == ["add_surrogate"]


def test_unlink_records_the_group_that_added_the_surrogate():
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Grouped")
    surrogate_id, surrogate_uid = _new_surrogate()
    _exec(
        "INSERT INTO activity_surrogate (soa_id, activity_uid, surrogate_uid,"
        " concept_group_uid) VALUES (?,?,?,?)",
        (soa_id, activity_uid, surrogate_uid, "ConceptGroup_443"),
    )

    _unlink_api(soa_id, activity_id, surrogate_id, surrogate_uid)

    ((action, before, _),) = _link_audit(soa_id, activity_id)
    assert (action, before["concept_group_uid"]) == (
        "remove_surrogate",
        "ConceptGroup_443",
    )


def _delete_api(surrogate_id: int) -> int:
    return client.delete(f"/bc-surrogates/{surrogate_id}").status_code


def _delete_ui(surrogate_id: int) -> int:
    return client.post(
        f"/ui/bc-surrogates/{surrogate_id}/delete",
        follow_redirects=False,
    ).status_code


@pytest.mark.parametrize("delete", [_delete_api, _delete_ui], ids=["api", "ui"])
def test_delete_audits_each_linked_activity(delete):
    soa_id = _new_soa()
    first_id, first_uid = _new_activity(soa_id, "First")
    second_id, second_uid = _new_activity(soa_id, "Second")
    surrogate_id, surrogate_uid = _new_surrogate()
    for activity_id in (first_id, second_id):
        _link_api(soa_id, activity_id, surrogate_id, surrogate_uid)

    assert delete(surrogate_id) in (200, 303)

    removed = {
        "surrogate_uid": surrogate_uid,
        "name": "Pain score",
        "concept_group_uid": None,
        "reason": "surrogate deleted",
    }
    for activity_id in (first_id, second_id):
        assert _link_audit(soa_id, activity_id)[-1] == (
            "remove_surrogate",
            removed,
            None,
        )
    # Surrogates are global (#467): the delete entry has no soa_id and
    # names every study's activities it was removed from.
    ((before,),) = _query(
        "SELECT before_json FROM biomedical_concept_surrogate_audit"
        " WHERE soa_id IS NULL AND surrogate_id=? AND action='delete'",
        (surrogate_id,),
    )
    assert json.loads(before)["activities"] == [
        {"soa_id": soa_id, "activity_uid": uid}
        for uid in sorted([first_uid, second_uid])
    ]


def test_failed_delete_leaves_links_and_no_audit(monkeypatch):
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id, "Kept")
    surrogate_id, surrogate_uid = _new_surrogate()
    _link_api(soa_id, activity_id, surrogate_id, surrogate_uid)

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    # The surrogate's own delete entry is written last, after the
    # per-activity entries: failing it must roll all of them back.
    monkeypatch.setattr(bc_surrogates, "_record_bc_surrogate_audit", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    assert failing.delete(f"/bc-surrogates/{surrogate_id}").status_code == 500

    assert _query(
        "SELECT COUNT(*) FROM activity_surrogate WHERE soa_id=? AND surrogate_uid=?",
        (soa_id, surrogate_uid),
    ) == [(1,)]
    assert [a for a, _, _ in _link_audit(soa_id, activity_id)] == ["add_surrogate"]


@pytest.mark.parametrize("path", ["api", "ui"])
def test_surrogate_audit_joins_the_transaction(monkeypatch, path):
    calls = []
    real = bc_surrogates._record_bc_surrogate_audit

    def _spy(*args, **kwargs):
        calls.append((args[1], kwargs.get("cur")))
        return real(*args, **kwargs)

    monkeypatch.setattr(bc_surrogates, "_record_bc_surrogate_audit", _spy)
    if path == "api":
        surrogate_id, _ = _new_surrogate()
        client.patch(f"/bc-surrogates/{surrogate_id}", json={"label": "L"})
        _delete_api(surrogate_id)
    else:
        name = f"Ui surrogate {uuid.uuid4().hex[:8]}"
        client.post(
            "/ui/bc-surrogates/create",
            data={"name": name},
            follow_redirects=False,
        )
        ((surrogate_id,),) = _query(
            "SELECT id FROM biomedical_concept_surrogate WHERE name=?", (name,)
        )
        client.post(
            f"/ui/bc-surrogates/{surrogate_id}/update",
            data={"name": "Renamed"},
            follow_redirects=False,
        )
        _delete_ui(surrogate_id)

    assert [action for action, _ in calls] == ["create", "update", "delete"]
    assert all(cur is not None for _, cur in calls)
