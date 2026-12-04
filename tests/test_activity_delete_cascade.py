"""Deleting an activity removes everything that refers to it (#444).

The API and UI deletes, and matrix import with reset, used to leave
rows behind in the tables keyed on the activity. They now share
delete_activity_cascade, and m0125 clears leftovers that already
exist.
"""

import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0125_remove_orphaned_activity_rows import (
    m0125_remove_orphaned_activity_rows,
)

client = TestClient(app)

BY_ID = (
    "matrix_cells",
    "activity_concept",
    "activity_concept_dss",
    "activity_concept_crf",
)
BY_UID = ("activity_surrogate", "activity_grouping_extension")

_created_soas: list = []


@pytest.fixture(autouse=True)
def _offline_and_clean(monkeypatch):
    """No network, and drop the studies a test made afterwards, so
    the test DB's global concept counts stay stable."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])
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


def _new_soa() -> int:
    r = client.post(
        "/soa",
        json={"name": "Cascade", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"},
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


def _add_concept(soa_id: int, activity_id: int, activity_uid: str, code: str):
    """An activity concept with its biomedical concept, as a group
    assignment would create it."""
    from soa_builder.web.services.concepts import _upsert_biomedical_concept
    from soa_builder.web.utils import get_next_concept_uid

    conn = _connect()
    try:
        cur = conn.cursor()
        concept_uid = get_next_concept_uid(cur, soa_id)
        cur.execute(
            "INSERT INTO activity_concept (soa_id, activity_id, activity_uid,"
            " concept_uid, concept_code, concept_title) VALUES (?,?,?,?,?,?)",
            (soa_id, activity_id, activity_uid, concept_uid, code, f"Title {code}"),
        )
        _upsert_biomedical_concept(cur, soa_id, concept_uid, f"Title {code}", code)
        conn.commit()
    finally:
        conn.close()
    return concept_uid


def _populate(soa_id: int, activity_id: int, activity_uid: str) -> None:
    """One row in every table that refers to the activity."""
    _add_concept(soa_id, activity_id, activity_uid, "C444")
    _exec(
        "INSERT INTO matrix_cells (soa_id, activity_id, status) VALUES (?,?,?)",
        (soa_id, activity_id, "X"),
    )
    _exec(
        "INSERT INTO activity_concept_dss (soa_id, activity_id, concept_code,"
        " dss_title, dss_href) VALUES (?,?,?,?,?)",
        (soa_id, activity_id, "C444", "DSS", "/dss"),
    )
    _exec(
        "INSERT INTO activity_concept_crf (soa_id, activity_id, concept_code,"
        " crf_title, crf_href) VALUES (?,?,?,?,?)",
        (soa_id, activity_id, "C444", "CRF", "/crf"),
    )
    # Surrogates are global (#467): studies share the definition.
    _exec(
        "INSERT OR IGNORE INTO biomedical_concept_surrogate (surrogate_uid, name)"
        " VALUES (?,?)",
        (f"BCS_{activity_uid}", "Surrogate"),
    )
    _exec(
        "INSERT INTO activity_surrogate (soa_id, activity_uid, surrogate_uid)"
        " VALUES (?,?,?)",
        (soa_id, activity_uid, f"BCS_{activity_uid}"),
    )
    _exec(
        "INSERT INTO activity_grouping_extension (soa_id, activity_uid,"
        " concept_group_uid) VALUES (?,?,?)",
        (soa_id, activity_uid, "cdisc:444"),
    )


def _remaining(soa_id: int, activity_id: int, activity_uid: str) -> dict:
    counts = {
        table: _query(
            f"SELECT COUNT(*) FROM {table} WHERE soa_id=? AND activity_id=?",
            (soa_id, activity_id),
        )[0][0]
        for table in BY_ID
    }
    counts.update(
        {
            table: _query(
                f"SELECT COUNT(*) FROM {table} WHERE soa_id=? AND activity_uid=?",
                (soa_id, activity_uid),
            )[0][0]
            for table in BY_UID
        }
    )
    return counts


NOTHING = dict.fromkeys(BY_ID + BY_UID, 0)


def _delete_api(soa_id: int, activity_id: int) -> None:
    r = client.delete(f"/soa/{soa_id}/activities/{activity_id}")
    assert r.status_code == 200, r.text


def _delete_ui(soa_id: int, activity_id: int) -> None:
    r = client.post(
        f"/ui/soa/{soa_id}/activities/{activity_id}/delete", follow_redirects=False
    )
    assert r.status_code == 303, r.text


DELETES = pytest.mark.parametrize(
    "delete", [_delete_api, _delete_ui], ids=["api", "ui"]
)


@DELETES
def test_delete_leaves_nothing_behind(delete):
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Gone")
    _populate(soa_id, activity_id, activity_uid)

    delete(soa_id, activity_id)

    assert _remaining(soa_id, activity_id, activity_uid) == NOTHING


@DELETES
def test_delete_cleans_up_only_unused_concepts(delete):
    soa_id = _new_soa()
    gone_id, gone_uid = _new_activity(soa_id, "Gone")
    kept_id, kept_uid = _new_activity(soa_id, "Kept")
    only_gone = _add_concept(soa_id, gone_id, gone_uid, "C4441")
    _add_concept(soa_id, gone_id, gone_uid, "C4442")
    shared = _add_concept(soa_id, kept_id, kept_uid, "C4442")

    delete(soa_id, gone_id)

    concepts = {
        uid
        for (uid,) in _query(
            "SELECT biomedical_concept_uid FROM biomedical_concept WHERE soa_id=?",
            (soa_id,),
        )
    }
    assert only_gone not in concepts
    assert shared in concepts


@DELETES
def test_delete_audit_records_what_went_with_the_activity(delete):
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Audited")
    _populate(soa_id, activity_id, activity_uid)

    delete(soa_id, activity_id)

    ((before,),) = _query(
        "SELECT before_json FROM activity_audit WHERE soa_id=? AND activity_id=?"
        " AND action='delete'",
        (soa_id, activity_id),
    )
    before = json.loads(before)
    assert before["activity_uid"] == activity_uid
    assert before["name"] == "Audited"
    assert before["concept_codes"] == ["C444"]
    assert before["surrogate_uids"] == [f"BCS_{activity_uid}"]


def test_failed_delete_changes_nothing(monkeypatch):
    from soa_builder.web.services import concepts

    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Survivor")
    _populate(soa_id, activity_id, activity_uid)
    before = _remaining(soa_id, activity_id, activity_uid)

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(concepts, "_delete_activity_concepts", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    assert failing.delete(f"/soa/{soa_id}/activities/{activity_id}").status_code == 500

    assert _query("SELECT 1 FROM activity WHERE id=?", (activity_id,)) == [(1,)]
    assert _remaining(soa_id, activity_id, activity_uid) == before
    assert (
        _query(
            "SELECT COUNT(*) FROM activity_audit WHERE soa_id=? AND activity_id=?"
            " AND action='delete'",
            (soa_id, activity_id),
        )[0][0]
        == 0
    )


def test_matrix_import_reset_leaves_nothing_behind():
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Replaced")
    _populate(soa_id, activity_id, activity_uid)

    r = client.post(
        f"/soa/{soa_id}/matrix/import",
        json={
            "instances": [{"name": "V1"}],
            "activities": [{"name": "New", "statuses": ["X"]}],
            "reset": True,
        },
    )
    assert r.status_code == 200, r.text

    assert _remaining(soa_id, activity_id, activity_uid) == NOTHING


def test_migration_removes_leftovers_and_keeps_live_rows():
    soa_id = _new_soa()
    live_id, live_uid = _new_activity(soa_id, "Live")
    gone_id, gone_uid = _new_activity(soa_id, "Gone")
    _populate(soa_id, live_id, live_uid)
    _populate(soa_id, gone_id, gone_uid)
    orphan_concept = _query(
        "SELECT concept_uid FROM activity_concept WHERE activity_id=?", (gone_id,)
    )[0][0]
    # Leftovers as the old deletes made them: the activity row only.
    _exec("DELETE FROM activity WHERE id=?", (gone_id,))

    m0125_remove_orphaned_activity_rows()
    m0125_remove_orphaned_activity_rows()

    assert _remaining(soa_id, gone_id, gone_uid) == NOTHING
    assert all(_remaining(soa_id, live_id, live_uid).values())
    # C444 is still used by the live activity, so its concept stays;
    # the orphan's own biomedical concept row is gone.
    assert (
        _query(
            "SELECT COUNT(*) FROM biomedical_concept WHERE soa_id=?"
            " AND biomedical_concept_uid=?",
            (soa_id, orphan_concept),
        )[0][0]
        == 0
    )
