"""The CDISC concept group sync audits its changes and keeps groups
studies still use (#455).

A CDISC group whose value disappears upstream is deleted only when no
study refers to it. Otherwise it is kept, marked withdrawn, so study
data never changes without someone acting. Every change the sync
makes to a group is recorded in concept_group_audit.
"""

import json
import sqlite3
import uuid

import pytest
import requests
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0128_concept_group_withdrawn import (
    m0128_concept_group_withdrawn,
)
from soa_builder.web.routers.concept_groups import (
    _bc_grouping_cache,
    sync_cdisc_concept_groups,
)

client = TestClient(app)

SCHEMES = [
    {"scheme_id": "coa_type", "name": "COA Type"},
    {"scheme_id": "concept_group", "name": "Concept Group"},
]
BCS_ALL = [
    {"bc_id": "C1", "short_name": "Weight", "ncit_code": "C1"},
    {"bc_id": "C2", "short_name": "Height", "ncit_code": "C2"},
    {"bc_id": "NEW_1", "short_name": "Retired Thing", "ncit_code": "nan"},
]


class _Response:
    def __init__(self, items):
        self._payload = {"items": items, "total": len(items)}

    def json(self):
        return self._payload

    def raise_for_status(self):
        pass


def _fake_get(schemes, values, assignments, bcs):
    """The bc-grouping service's four list endpoints."""
    by_path = {
        "/biomedical-concepts": bcs,
        "/classification-schemes": schemes,
        "/classification-values": values,
        "/classification-assignments": assignments,
    }

    def fake_get(url, params=None, timeout=None):
        for path, items in by_path.items():
            if url.endswith(path):
                return _Response(items)
        raise requests.exceptions.ConnectionError(f"Unexpected URL: {url}")

    return fake_get


VS = "cdisc:concept_group:cg_v1"
COA = "cdisc:coa_type:coa_v1"

_created_soas: list = []


def _upstream(vs_label="Vital Signs", vs_codes=("C1", "C2"), include_vs=True):
    values = [
        {
            "value_id": "coa_v1",
            "scheme_id": "coa_type",
            "label": "Clinician Reported",
            "description": "",
        }
    ]
    assignments = [
        {
            "assignment_id": "a1",
            "bc_id": "C1",
            "scheme_id": "coa_type",
            "value_id": "coa_v1",
        },
    ]
    if include_vs:
        values.append(
            {
                "value_id": "cg_v1",
                "scheme_id": "concept_group",
                "label": vs_label,
                "description": "",
            }
        )
        assignments += [
            {
                "assignment_id": f"vs_{code}",
                "bc_id": code,
                "scheme_id": "concept_group",
                "value_id": "cg_v1",
            }
            for code in vs_codes
        ]
    return values, assignments


def _sync(monkeypatch, **kwargs):
    values, assignments = _upstream(**kwargs)
    monkeypatch.setattr(
        "requests.get", _fake_get(SCHEMES, values, assignments, BCS_ALL)
    )
    _bc_grouping_cache["data"] = None
    result = sync_cdisc_concept_groups(force=True)
    assert result["synced"], result
    return result


def _wipe_groups(cur):
    cur.execute("DELETE FROM concept_group_concept")
    cur.execute("DELETE FROM concept_group")
    cur.execute(
        "DELETE FROM concept_group_audit WHERE concept_group_uid LIKE 'cdisc:%'"
    )


@pytest.fixture(autouse=True)
def _offline_and_clean(monkeypatch):
    """No network, a clean group table, and the studies a test made
    dropped afterwards."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])
    for name in (
        "_enrich_biomedical_concept_bg",
        "_enrich_code_bg",
        "_populate_biomedical_concept_properties_bg",
    ):
        monkeypatch.setattr(concepts, name, lambda *args, **kwargs: None)
    conn = _connect()
    try:
        _wipe_groups(conn.cursor())
        conn.commit()
    finally:
        conn.close()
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
        _wipe_groups(cur)
        conn.commit()
    finally:
        conn.close()
    _created_soas.clear()
    _bc_grouping_cache["data"] = None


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


def _audit(uid: str) -> list:
    rows = _query(
        "SELECT action, before_json, after_json FROM concept_group_audit"
        " WHERE concept_group_uid=? ORDER BY id",
        (uid,),
    )
    return [
        (a, json.loads(b) if b else None, json.loads(c) if c else None)
        for a, b, c in rows
    ]


def _actions(uid: str) -> list:
    return [a for a, _, _ in _audit(uid)]


def _group(uid: str):
    rows = _query(
        "SELECT id, name, withdrawn_at FROM concept_group WHERE concept_group_uid=?",
        (uid,),
    )
    return rows[0] if rows else None


def _new_activity() -> tuple:
    r = client.post(
        "/soa", json={"name": "Sync", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"}
    )
    assert r.status_code == 200, r.text
    soa_id = r.json()["id"]
    _created_soas.append(soa_id)
    r = client.post(f"/soa/{soa_id}/activities", json={"name": "Vitals"})
    assert r.status_code == 200, r.text
    return soa_id, r.json()["activity_id"]


def _assign_ui(soa_id: int, activity_id: int, uid: str):
    return client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/add",
        data={"concept_group_uid": uid},
    )


def _activity_rows(soa_id: int, activity_id: int) -> dict:
    return {
        "concepts": _query(
            "SELECT concept_code FROM activity_concept WHERE soa_id=?"
            " AND activity_id=? AND concept_group_uid=? ORDER BY concept_code",
            (soa_id, activity_id, VS),
        ),
        "dss": _query(
            "SELECT concept_code FROM activity_concept_dss WHERE soa_id=?"
            " AND activity_id=?",
            (soa_id, activity_id),
        ),
        "extensions": _query(
            "SELECT COUNT(*) FROM activity_grouping_extension WHERE soa_id=?"
            " AND concept_group_uid=?",
            (soa_id, VS),
        ),
    }


def _used_group(monkeypatch) -> tuple:
    """A synced VS group assigned to an activity, with a DSS
    assignment and a grouping extension."""
    _sync(monkeypatch)
    soa_id, activity_id = _new_activity()
    assert _assign_ui(soa_id, activity_id, VS).status_code == 200
    _exec(
        "INSERT INTO activity_concept_dss (soa_id, activity_id, concept_code,"
        " dss_title, dss_href) VALUES (?,?,?,?,?)",
        (soa_id, activity_id, "C1", "DSS C1", "/dss/C1"),
    )
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    _exec(
        "INSERT INTO activity_grouping_extension (soa_id, activity_uid,"
        " concept_group_uid) VALUES (?,?,?)",
        (soa_id, activity_uid, VS),
    )
    return soa_id, activity_id


# --- the sync's changes are audited ---------------------------------


def test_first_sync_records_create_and_unchanged_sync_records_nothing(
    monkeypatch,
):
    _sync(monkeypatch)
    assert _actions(VS) == ["create"]
    assert _actions(COA) == ["create"]
    _, before, after = _audit(VS)[0]
    assert before is None
    assert after["name"] == "Vital Signs"
    assert after["concepts"] == ["C1", "C2"]

    _sync(monkeypatch)
    assert _actions(VS) == ["create"]
    assert _actions(COA) == ["create"]


def test_rename_and_member_changes_are_audited(monkeypatch):
    _sync(monkeypatch)
    _sync(monkeypatch, vs_label="Vitals", vs_codes=("C2", "NEW_1"))

    assert _actions(VS) == ["create", "update", "add_concepts", "remove_concepts"]
    entries = _audit(VS)
    assert (entries[1][1]["name"], entries[1][2]["name"]) == ("Vital Signs", "Vitals")
    assert entries[2][2]["concepts"] == ["C1", "C2", "NEW_1"]
    assert entries[3][2]["concepts"] == ["C2", "NEW_1"]


# --- a group removed upstream ---------------------------------------


def test_unused_group_removed_upstream_is_deleted(monkeypatch):
    _sync(monkeypatch)
    result = _sync(monkeypatch, include_vs=False)

    assert _group(VS) is None
    assert _query(
        "SELECT COUNT(*) FROM concept_group_concept WHERE concept_group_uid=?", (VS,)
    ) == [(0,)]
    action, before, after = _audit(VS)[-1]
    assert action == "delete"
    assert before["reason"] == "removed upstream"
    assert after is None
    assert result["removed"] == 1


def test_used_group_removed_upstream_is_withdrawn_and_study_unchanged(
    monkeypatch,
):
    soa_id, activity_id = _used_group(monkeypatch)
    rows_before = _activity_rows(soa_id, activity_id)

    _sync(monkeypatch, include_vs=False)

    group = _group(VS)
    assert group is not None and group[2]
    assert _actions(VS)[-1] == "withdraw"
    assert _activity_rows(soa_id, activity_id) == rows_before
    assert rows_before["concepts"] and rows_before["dss"]


def test_withdrawn_group_is_hidden_and_cannot_be_assigned(monkeypatch):
    from soa_builder.web.services.concepts import _get_concept_group_sections

    _used_group(monkeypatch)
    _sync(monkeypatch, include_vs=False)

    listed = {
        g["concept_group_uid"]
        for section in _get_concept_group_sections()
        for g in section["groups"]
    }
    assert VS not in listed and COA in listed

    soa_id, activity_id = _new_activity()
    r = _assign_ui(soa_id, activity_id, VS)
    assert r.status_code == 400
    assert "withdrawn" in r.text
    group_id = _group(VS)[0]
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}")
    assert r.status_code == 400


def test_withdrawn_group_shows_in_cell_and_can_be_removed(monkeypatch):
    soa_id, activity_id = _used_group(monkeypatch)
    _sync(monkeypatch, include_vs=False)

    from soa_builder.web.routers.bc_surrogates import _render_concepts_cell
    from starlette.requests import Request

    request = Request({"type": "http", "method": "GET", "headers": []})
    html = _render_concepts_cell(request, soa_id, activity_id).body.decode()
    assert "withdrawn upstream" in html

    group_id = _group(VS)[0]
    r = client.delete(
        f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}"
    )
    assert r.status_code == 200, r.text
    assert _activity_rows(soa_id, activity_id)["concepts"] == []
    removed = _query(
        "SELECT COUNT(*) FROM activity_audit WHERE soa_id=? AND activity_id=?"
        " AND action='remove_concept_group'",
        (soa_id, activity_id),
    )
    assert removed == [(1,)]


def test_withdrawn_group_is_deleted_once_unused(monkeypatch):
    soa_id, activity_id = _used_group(monkeypatch)
    _sync(monkeypatch, include_vs=False)
    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/concept-groups/remove",
        data={"concept_group_uid": VS},
    )
    assert r.status_code == 200, r.text
    _exec("DELETE FROM activity_grouping_extension WHERE concept_group_uid=?", (VS,))

    _sync(monkeypatch, include_vs=False)

    assert _group(VS) is None
    assert _actions(VS)[-2:] == ["withdraw", "delete"]


def test_withdrawn_group_back_upstream_is_restored(monkeypatch):
    _used_group(monkeypatch)
    _sync(monkeypatch, include_vs=False)
    _sync(monkeypatch)

    assert _group(VS)[2] is None
    assert _actions(VS)[-1] == "restore"
    _sync(monkeypatch)
    assert _actions(VS)[-1] == "restore"


# --- failures --------------------------------------------------------


def test_empty_upstream_changes_nothing(monkeypatch):
    _sync(monkeypatch)
    audited = len(_audit(VS))
    monkeypatch.setattr("requests.get", _fake_get(SCHEMES, [], [], BCS_ALL))
    _bc_grouping_cache["data"] = None
    sync_cdisc_concept_groups(force=True)

    assert _group(VS) is not None and _group(VS)[2] is None
    assert _group(COA) is not None
    assert len(_audit(VS)) == audited


def test_failed_sync_changes_nothing(monkeypatch):
    from soa_builder.web.routers import concept_groups

    _sync(monkeypatch)
    audited = len(_audit(VS))

    def _fail(*args, **kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(concept_groups, "_record_concept_group_audit", _fail)
    values, assignments = _upstream(vs_label="Vitals", include_vs=True)
    monkeypatch.setattr(
        "requests.get", _fake_get(SCHEMES, values, assignments, BCS_ALL)
    )
    _bc_grouping_cache["data"] = None
    result = sync_cdisc_concept_groups(force=True)

    assert not result["synced"]
    assert _group(VS)[1] == "Vital Signs"
    assert len(_audit(VS)) == audited


# --- migration -------------------------------------------------------


def test_migration_adds_placeholder_for_dangling_cdisc_uid():
    soa_id, activity_id = _new_activity()
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    dangling = "cdisc:concept_group:gone_v9"
    _exec(
        "INSERT INTO activity_concept (soa_id, activity_id, activity_uid,"
        " concept_code, concept_title, concept_group_uid) VALUES (?,?,?,?,?,?)",
        (soa_id, activity_id, activity_uid, "C9", "Gone", dangling),
    )

    m0128_concept_group_withdrawn()
    m0128_concept_group_withdrawn()

    rows = _query(
        "SELECT source, cdisc_scheme_id, cdisc_value_id, withdrawn_at"
        " FROM concept_group WHERE concept_group_uid=?",
        (dangling,),
    )
    assert len(rows) == 1
    source, scheme_id, value_id, withdrawn_at = rows[0]
    assert (source, scheme_id, value_id) == ("cdisc", "concept_group", "gone_v9")
    assert withdrawn_at
