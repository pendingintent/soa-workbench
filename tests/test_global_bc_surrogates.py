"""BC Surrogates are global (issue #467).

A surrogate definition (biomedical_concept_surrogate) is shared by
every study on the workbench, like a Custom Concept Group: it has no
soa_id and its uid (BiomedicalConceptSurrogate_N) is numbered across
the workbench. Assigning a surrogate to an activity
(activity_surrogate) stays per study.
"""

import json
import sqlite3
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0129_global_bc_surrogates import (
    m0129_global_bc_surrogates,
)

client = TestClient(app)

PREFIX = "BiomedicalConceptSurrogate_"


@pytest.fixture(autouse=True)
def _offline_concepts(monkeypatch):
    """UI routes read the CDISC Library; no network."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])


_created_soas: list = []
_created_surrogates: list = []


@pytest.fixture(autouse=True)
def _cleanup():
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
        for surrogate_id in _created_surrogates:
            cur.execute(
                "DELETE FROM biomedical_concept_surrogate WHERE id=?",
                (surrogate_id,),
            )
        conn.commit()
    finally:
        conn.close()
    _created_soas.clear()
    _created_surrogates.clear()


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


def _number(uid: str) -> int:
    assert uid.startswith(PREFIX), uid
    return int(uid[len(PREFIX) :])


def _new_soa(name: str = "Global") -> int:
    r = client.post(
        "/soa",
        json={"name": f"{name} {uuid.uuid4().hex[:6]}"},
    )
    assert r.status_code == 200, r.text
    _created_soas.append(r.json()["id"])
    return r.json()["id"]


def _new_activity(soa_id: int, name: str = "Assessment") -> tuple:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": name})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    return activity_id, activity_uid


def _new_surrogate(name: str = "Pain score", **fields) -> dict:
    r = client.post("/bc-surrogates", json={"name": name, **fields})
    assert r.status_code == 200, r.text
    _created_surrogates.append(r.json()["id"])
    return r.json()


def _link(soa_id: int, activity_id: int, surrogate_id: int) -> None:
    r = client.post(
        f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}"
    )
    assert r.status_code == 200, r.text


def _surrogate_audit(surrogate_id: int) -> list:
    """The definition's own audit (no soa_id). Other tests write
    study-scoped rows with made-up surrogate ids, which must not
    match."""
    rows = _query(
        "SELECT soa_id, action, before_json, after_json"
        " FROM biomedical_concept_surrogate_audit"
        " WHERE soa_id IS NULL AND surrogate_id=? ORDER BY id",
        (surrogate_id,),
    )
    return [
        (soa_id, action, json.loads(b) if b else None, json.loads(a) if a else None)
        for soa_id, action, b, a in rows
    ]


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


def test_definition_table_has_no_soa_id_and_unique_uid():
    columns = {r[1] for r in _query("PRAGMA table_info(biomedical_concept_surrogate)")}
    assert "soa_id" not in columns
    surrogate = _new_surrogate()
    with pytest.raises(sqlite3.IntegrityError):
        _exec(
            "INSERT INTO biomedical_concept_surrogate (surrogate_uid, name)"
            " VALUES (?, 'Duplicate')",
            (surrogate["surrogate_uid"],),
        )


def test_surrogate_audit_allows_no_soa_id():
    (soa_id_col,) = [
        r
        for r in _query("PRAGMA table_info(biomedical_concept_surrogate_audit)")
        if r[1] == "soa_id"
    ]
    assert soa_id_col[3] == 0  # notnull flag


# ---------------------------------------------------------------------------
# UIDs
# ---------------------------------------------------------------------------


def test_uids_are_global_and_never_reused():
    first = _new_surrogate("First")
    second = _new_surrogate("Second")
    assert _number(second["surrogate_uid"]) > _number(first["surrogate_uid"])

    assert client.delete(f"/bc-surrogates/{second['id']}").status_code == 200
    third = _new_surrogate("Third")
    assert _number(third["surrogate_uid"]) > _number(second["surrogate_uid"])


def test_uid_only_in_the_audit_is_never_issued():
    latest = _number(_new_surrogate("Latest")["surrogate_uid"])
    ghost = f"{PREFIX}{latest + 50}"
    _exec(
        "INSERT INTO biomedical_concept_surrogate_audit"
        " (soa_id, surrogate_id, action, before_json, after_json, performed_at)"
        " VALUES (NULL, NULL, 'delete', ?, NULL, '2026-01-01')",
        (json.dumps({"surrogate_uid": ghost}),),
    )

    assert _number(_new_surrogate("After ghost")["surrogate_uid"]) > latest + 50


# ---------------------------------------------------------------------------
# Global CRUD and audit
# ---------------------------------------------------------------------------


def test_crud_is_global_and_audited_without_a_study():
    created = _new_surrogate("Tumor size", label="TS")
    assert created["label"] == "TS"

    listed = client.get("/bc-surrogates").json()
    assert any(s["id"] == created["id"] for s in listed)

    r = client.patch(f"/bc-surrogates/{created['id']}", json={"label": "Tumour"})
    assert r.status_code == 200, r.text
    assert r.json()["label"] == "Tumour"

    audit = _surrogate_audit(created["id"])
    assert [(soa_id, action) for soa_id, action, _, _ in audit] == [
        (None, "create"),
        (None, "update"),
    ]


def test_missing_surrogate_is_404():
    assert client.patch("/bc-surrogates/999999", json={"name": "X"}).status_code == 404
    assert client.delete("/bc-surrogates/999999").status_code == 404


def test_blank_name_is_rejected():
    assert client.post("/bc-surrogates", json={"name": "  "}).status_code == 400


def test_study_scoped_definition_routes_are_gone():
    soa_id = _new_soa()
    surrogate = _new_surrogate()
    assert (
        client.post(f"/soa/{soa_id}/bc-surrogates", json={"name": "X"}).status_code
        == 405
    )
    assert client.patch(
        f"/soa/{soa_id}/bc-surrogates/{surrogate['id']}", json={"name": "X"}
    ).status_code in (404, 405)
    assert client.delete(
        f"/soa/{soa_id}/bc-surrogates/{surrogate['id']}"
    ).status_code in (404, 405)


# ---------------------------------------------------------------------------
# Sharing across studies
# ---------------------------------------------------------------------------


def test_one_surrogate_is_assigned_in_two_studies():
    from usdm.generate_activities import build_usdm_activities
    from usdm.generate_bc_surrogates import build_usdm_bc_surrogates

    surrogate = _new_surrogate("Shared", label="Shared label")
    unused = _new_surrogate("Unused")
    studies = []
    for _ in range(2):
        soa_id = _new_soa()
        activity_id, _ = _new_activity(soa_id)
        _link(soa_id, activity_id, surrogate["id"])
        studies.append(soa_id)

    for soa_id in studies:
        usdm = build_usdm_bc_surrogates(soa_id)
        assert [s["id"] for s in usdm] == [surrogate["surrogate_uid"]]
        assert usdm[0]["label"] == "Shared label"
        (activity,) = build_usdm_activities(soa_id)
        assert activity["bcSurrogateIds"] == [surrogate["surrogate_uid"]]
        used = client.get(f"/soa/{soa_id}/bc-surrogates").json()
        assert [s["id"] for s in used] == [surrogate["id"]]
        assert unused["id"] not in {s["id"] for s in used}


def test_editing_a_definition_changes_every_study():
    from usdm.generate_bc_surrogates import build_usdm_bc_surrogates

    surrogate = _new_surrogate("Before")
    studies = []
    for _ in range(2):
        soa_id = _new_soa()
        activity_id, _ = _new_activity(soa_id)
        _link(soa_id, activity_id, surrogate["id"])
        studies.append(soa_id)

    client.patch(f"/bc-surrogates/{surrogate['id']}", json={"name": "After"})

    for soa_id in studies:
        assert [s["name"] for s in build_usdm_bc_surrogates(soa_id)] == ["After"]


def test_activity_picker_offers_surrogates_from_anywhere():
    from soa_builder.web.services.concepts import _get_activity_surrogates

    surrogate = _new_surrogate("Picker")
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id)

    available, selected, _ = _get_activity_surrogates(soa_id, activity_id)
    assert surrogate["surrogate_uid"] in {s["surrogate_uid"] for s in available}
    assert selected == []


def test_ui_link_by_uid_works_for_any_study():
    surrogate = _new_surrogate("Ui link")
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id)

    r = client.post(
        f"/ui/soa/{soa_id}/activity/{activity_id}/bc-surrogates/add",
        data={"surrogate_uid": surrogate["surrogate_uid"]},
    )
    assert r.status_code == 200, r.text
    assert _query(
        "SELECT surrogate_uid FROM activity_surrogate"
        " WHERE soa_id=? AND activity_uid=?",
        (soa_id, activity_uid),
    ) == [(surrogate["surrogate_uid"],)]


def test_group_assignment_adds_member_surrogates_from_any_study():
    surrogate = _new_surrogate("Group member")
    r = client.post("/concept-groups", json={"name": f"G {uuid.uuid4().hex[:6]}"})
    group = r.json()
    r = client.post(
        f"/ui/concept-groups/{group['id']}/surrogates/add",
        data={"surrogate_id": surrogate["id"]},
        follow_redirects=False,
    )
    assert r.status_code == 303, r.text
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id)

    r = client.post(
        f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group['id']}"
    )
    assert r.status_code == 200, r.text

    assert _query(
        "SELECT surrogate_uid, concept_group_uid FROM activity_surrogate"
        " WHERE soa_id=? AND activity_uid=?",
        (soa_id, activity_uid),
    ) == [(surrogate["surrogate_uid"], group["concept_group_uid"])]
    _exec(
        "DELETE FROM concept_group WHERE concept_group_uid=?",
        (group["concept_group_uid"],),
    )


# ---------------------------------------------------------------------------
# Deletes
# ---------------------------------------------------------------------------


def test_deleting_a_study_keeps_the_definition():
    surrogate = _new_surrogate("Survivor")
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id)
    _link(soa_id, activity_id, surrogate["id"])
    ((name,),) = _query("SELECT name FROM soa WHERE id=?", (soa_id,))

    r = client.post(f"/ui/soa/{soa_id}/delete", data={"confirm_study_id": name})
    assert r.status_code == 200, r.text

    assert _query(
        "SELECT name FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate["id"],),
    ) == [("Survivor",)]
    assert _query(
        "SELECT COUNT(*) FROM activity_surrogate WHERE soa_id=?", (soa_id,)
    ) == [(0,)]


def test_deleting_a_surrogate_removes_it_from_every_study():
    surrogate = _new_surrogate("Doomed")
    assignments = []
    for _ in range(2):
        soa_id = _new_soa()
        activity_id, activity_uid = _new_activity(soa_id)
        _link(soa_id, activity_id, surrogate["id"])
        assignments.append((soa_id, activity_id, activity_uid))

    r = client.delete(f"/bc-surrogates/{surrogate['id']}")
    assert r.status_code == 200, r.text

    assert _query(
        "SELECT COUNT(*) FROM activity_surrogate WHERE surrogate_uid=?",
        (surrogate["surrogate_uid"],),
    ) == [(0,)]
    for soa_id, activity_id, _ in assignments:
        ((before,),) = _query(
            "SELECT before_json FROM activity_audit WHERE soa_id=? AND activity_id=?"
            " AND action='remove_surrogate'",
            (soa_id, activity_id),
        )
        assert json.loads(before)["reason"] == "surrogate deleted"
    (soa_id, action, before, after) = _surrogate_audit(surrogate["id"])[-1]
    assert (soa_id, action, after) == (None, "delete", None)
    assert before["affected_soa_ids"] == sorted(s for s, _, _ in assignments)
    assert before["activities"] == [
        {"soa_id": s, "activity_uid": uid} for s, _, uid in sorted(assignments)
    ]


def test_failed_delete_rolls_everything_back(monkeypatch):
    from soa_builder.web.routers import bc_surrogates

    surrogate = _new_surrogate("Kept")
    soa_id = _new_soa()
    activity_id, _ = _new_activity(soa_id)
    _link(soa_id, activity_id, surrogate["id"])

    def _fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("simulated failure")

    monkeypatch.setattr(bc_surrogates, "_record_bc_surrogate_audit", _fail)
    failing = TestClient(app, raise_server_exceptions=False)
    assert failing.delete(f"/bc-surrogates/{surrogate['id']}").status_code == 500

    assert _query(
        "SELECT COUNT(*) FROM activity_surrogate WHERE surrogate_uid=?",
        (surrogate["surrogate_uid"],),
    ) == [(1,)]
    assert _query(
        "SELECT COUNT(*) FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate["id"],),
    ) == [(1,)]


# ---------------------------------------------------------------------------
# Management page
# ---------------------------------------------------------------------------


def test_management_page_lists_surrogates_with_usage_warning():
    surrogate = _new_surrogate("Listed")
    soa_id = _new_soa("Warned")
    activity_id, _ = _new_activity(soa_id)
    _link(soa_id, activity_id, surrogate["id"])
    ((study_name,),) = _query("SELECT name FROM soa WHERE id=?", (soa_id,))

    r = client.get("/ui/bc-surrogates")

    assert r.status_code == 200
    assert "Listed" in r.text
    assert surrogate["surrogate_uid"] in r.text
    assert f"used by 1 activity in 1 study ({study_name})" in r.text


def _page_row(uid: str) -> str:
    """The management page's table row for the surrogate uid."""
    page = client.get("/ui/bc-surrogates").text
    start = page.index(f'<span class="obj-uid">{uid}</span>')
    return page[start : page.index("</tr>", start)]


def test_used_in_lists_each_study_and_activity():
    surrogate = _new_surrogate("Where used")
    first, second = sorted([_new_soa("First"), _new_soa("Second")])
    for soa_id, names in (
        (first, ["Weight", "Vital Signs"]),
        (second, ["Vital Signs"]),
    ):
        for name in names:
            activity_id, _ = _new_activity(soa_id, name)
            _link(soa_id, activity_id, surrogate["id"])

    row = _page_row(surrogate["surrogate_uid"])

    lines = [f"{first}: Vital Signs", f"{first}: Weight", f"{second}: Vital Signs"]
    positions = [row.index(f"<div>{line}</div>") for line in lines]
    assert positions == sorted(positions)
    # The count text is gone; the delete warning keeps its own wording.
    cells = row[: row.index("data-confirm")]
    assert "activities" not in cells and "studies" not in cells


def test_used_in_shows_the_uid_of_a_missing_activity():
    surrogate = _new_surrogate("Orphan link")
    soa_id = _new_soa()
    _exec(
        "INSERT INTO activity_surrogate (soa_id, activity_uid, surrogate_uid)"
        " VALUES (?, 'Activity_9999', ?)",
        (soa_id, surrogate["surrogate_uid"]),
    )

    assert f"<div>{soa_id}: Activity_9999</div>" in _page_row(
        surrogate["surrogate_uid"]
    )


def test_unused_surrogate_says_not_used():
    surrogate = _new_surrogate("Idle")

    assert "Not used" in _page_row(surrogate["surrogate_uid"])


def test_management_page_create_update_delete():
    r = client.post(
        "/ui/bc-surrogates/create",
        data={"name": "Ui made", "label": "UM"},
        follow_redirects=False,
    )
    assert r.status_code == 303
    assert r.headers["location"] == "/ui/bc-surrogates"
    ((surrogate_id,),) = _query(
        "SELECT id FROM biomedical_concept_surrogate WHERE name='Ui made'"
    )
    _created_surrogates.append(surrogate_id)

    r = client.post(
        f"/ui/bc-surrogates/{surrogate_id}/update",
        data={"name": "Ui renamed"},
        follow_redirects=False,
    )
    assert r.status_code == 303
    assert _query(
        "SELECT name, label FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate_id,),
    ) == [("Ui renamed", None)]

    r = client.post(f"/ui/bc-surrogates/{surrogate_id}/delete", follow_redirects=False)
    assert r.status_code == 303
    assert _query(
        "SELECT COUNT(*) FROM biomedical_concept_surrogate WHERE id=?",
        (surrogate_id,),
    ) == [(0,)]


def test_nav_and_activities_page_link_to_management_page():
    soa_id = _new_soa()
    r = client.get(f"/ui/soa/{soa_id}/activities")
    assert r.status_code == 200
    assert 'href="/ui/bc-surrogates"' in r.text
    assert f"/ui/soa/{soa_id}/bc-surrogates/create" not in r.text


# ---------------------------------------------------------------------------
# Migration (on a scratch database with the old per-study schema)
# ---------------------------------------------------------------------------

_OLD_SCHEMA = (
    """CREATE TABLE biomedical_concept_surrogate (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        soa_id INT NOT NULL,
        surrogate_uid TEXT NOT NULL,
        name TEXT NOT NULL,
        label TEXT,
        description TEXT,
        reference TEXT, concept_group_uid TEXT,
        UNIQUE(surrogate_uid, soa_id)
    )""",
    "CREATE INDEX idx_biomedical_concept_surrogate_soa"
    " ON biomedical_concept_surrogate(soa_id)",
    """CREATE TABLE activity_surrogate (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        soa_id INT NOT NULL,
        activity_uid TEXT NOT NULL,
        surrogate_uid TEXT NOT NULL, concept_group_uid TEXT,
        UNIQUE(soa_id, activity_uid, surrogate_uid)
    )""",
    """CREATE TABLE biomedical_concept_surrogate_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        soa_id INTEGER NOT NULL,
        surrogate_id INTEGER,
        action TEXT NOT NULL,
        before_json TEXT,
        after_json TEXT,
        performed_at TEXT NOT NULL
    )""",
    """CREATE TABLE global_uid_counter (
        prefix TEXT NOT NULL PRIMARY KEY,
        next_n INTEGER NOT NULL
    )""",
)


@pytest.fixture
def old_db(tmp_path, monkeypatch):
    """A scratch DB in the per-study layout, with colliding uids.

    SoA 3 and SoA 60 both have a BiomedicalConceptSurrogate_19; the
    one in SoA 3 is older. A deleted surrogate left _25 in the audit.
    """
    path = tmp_path / "old.db"
    monkeypatch.setenv("SOA_BUILDER_DB", str(path))
    conn = sqlite3.connect(path)
    for ddl in _OLD_SCHEMA:
        conn.execute(ddl)
    conn.executemany(
        "INSERT INTO biomedical_concept_surrogate"
        " (id, soa_id, surrogate_uid, name, label, concept_group_uid)"
        " VALUES (?,?,?,?,?,?)",
        [
            (1, 3, f"{PREFIX}19", "APOE Gene", "APOE", "ConceptGroup_2"),
            (2, 60, f"{PREFIX}19", "Adherence", None, None),
            (3, 60, f"{PREFIX}1", "Magnesium", None, None),
            (4, 3, f"{PREFIX}20", "Smoking", None, None),
        ],
    )
    conn.executemany(
        "INSERT INTO activity_surrogate (soa_id, activity_uid, surrogate_uid)"
        " VALUES (?,?,?)",
        [
            (3, "Activity_1", f"{PREFIX}19"),
            (60, "Activity_1", f"{PREFIX}19"),
            (60, "Activity_2", f"{PREFIX}1"),
        ],
    )
    conn.execute(
        "INSERT INTO biomedical_concept_surrogate_audit"
        " (soa_id, surrogate_id, action, before_json, performed_at)"
        " VALUES (3, 9, 'delete', ?, '2026-01-01')",
        (json.dumps({"surrogate_uid": f"{PREFIX}25"}),),
    )
    conn.commit()
    conn.close()
    return path


def _scratch(path, sql, args=()):
    conn = sqlite3.connect(path)
    try:
        return conn.execute(sql, args).fetchall()
    finally:
        conn.close()


def test_migration_renumbers_collisions_and_drops_soa_id(old_db):
    m0129_global_bc_surrogates()

    assert _scratch(
        old_db,
        "SELECT id, surrogate_uid, name, label, concept_group_uid"
        " FROM biomedical_concept_surrogate ORDER BY id",
    ) == [
        (1, f"{PREFIX}19", "APOE Gene", "APOE", "ConceptGroup_2"),
        (2, f"{PREFIX}26", "Adherence", None, None),
        (3, f"{PREFIX}1", "Magnesium", None, None),
        (4, f"{PREFIX}20", "Smoking", None, None),
    ]
    assert _scratch(
        old_db,
        "SELECT soa_id, activity_uid, surrogate_uid FROM activity_surrogate"
        " ORDER BY soa_id, activity_uid",
    ) == [
        (3, "Activity_1", f"{PREFIX}19"),
        (60, "Activity_1", f"{PREFIX}26"),
        (60, "Activity_2", f"{PREFIX}1"),
    ]
    columns = {
        r[1]
        for r in _scratch(old_db, "PRAGMA table_info(biomedical_concept_surrogate)")
    }
    assert "soa_id" not in columns
    with pytest.raises(sqlite3.IntegrityError):
        _scratch(
            old_db,
            "INSERT INTO biomedical_concept_surrogate (surrogate_uid, name)"
            f" VALUES ('{PREFIX}1', 'Dup')",
        )
    assert _scratch(
        old_db,
        "SELECT next_n FROM global_uid_counter WHERE prefix=?",
        (PREFIX,),
    ) == [(27,)]


def test_migration_keeps_audit_and_makes_soa_id_optional(old_db):
    m0129_global_bc_surrogates()

    assert _scratch(
        old_db,
        "SELECT soa_id, surrogate_id, action FROM biomedical_concept_surrogate_audit",
    ) == [(3, 9, "delete")]
    _scratch(
        old_db,
        "INSERT INTO biomedical_concept_surrogate_audit"
        " (soa_id, surrogate_id, action, performed_at)"
        " VALUES (NULL, 1, 'update', '2026-01-02')",
    )


def test_migration_is_idempotent(old_db):
    m0129_global_bc_surrogates()
    before = _scratch(old_db, "SELECT * FROM biomedical_concept_surrogate ORDER BY id")

    m0129_global_bc_surrogates()

    assert (
        _scratch(old_db, "SELECT * FROM biomedical_concept_surrogate ORDER BY id")
        == before
    )


# --- m0129 keeps its counters and runs as one transaction (#475) -------


def _scratch_write(path, *statements):
    """Run (sql, args) statements on the scratch DB and commit."""
    conn = sqlite3.connect(path)
    try:
        for sql, args in statements:
            conn.execute(sql, args)
        conn.commit()
    finally:
        conn.close()


def _sequence(path, table):
    rows = _scratch(path, "SELECT seq FROM sqlite_sequence WHERE name=?", (table,))
    return rows[0][0] if rows else None


def _insert_surrogate_id(path) -> int:
    """Insert a surrogate the way the app does and return its id."""
    conn = sqlite3.connect(path)
    try:
        cur = conn.execute(
            "INSERT INTO biomedical_concept_surrogate (surrogate_uid, name)"
            f" VALUES ('{PREFIX}900', 'New')"
        )
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def test_migration_never_reissues_a_deleted_surrogate_id(old_db):
    # Ids 5 and 6 existed once and were deleted.
    _scratch_write(
        old_db,
        (
            "UPDATE sqlite_sequence SET seq=6"
            " WHERE name='biomedical_concept_surrogate'",
            (),
        ),
    )

    m0129_global_bc_surrogates()

    # Past the old sequence (6) and the audited surrogate_id (9).
    assert _insert_surrogate_id(old_db) == 10


def test_migration_keeps_the_audit_sequence(old_db):
    _scratch_write(
        old_db,
        (
            "UPDATE sqlite_sequence SET seq=20"
            " WHERE name='biomedical_concept_surrogate_audit'",
            (),
        ),
    )

    m0129_global_bc_surrogates()

    assert _sequence(old_db, "biomedical_concept_surrogate_audit") == 20


def test_failed_migration_rolls_everything_back(old_db, monkeypatch):
    from soa_builder.web.migrations import m0129_global_bc_surrogates as m0129

    def _fail(cur):
        raise sqlite3.OperationalError("simulated failure")

    rebuild_audit_table = m0129._rebuild_audit_table
    monkeypatch.setattr(m0129, "_rebuild_audit_table", _fail)
    with pytest.raises(sqlite3.OperationalError):
        m0129_global_bc_surrogates()

    tables = {
        r[0]
        for r in _scratch(old_db, "SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert not {t for t in tables if t.endswith("_new")}
    columns = {
        r[1]
        for r in _scratch(old_db, "PRAGMA table_info(biomedical_concept_surrogate)")
    }
    assert "soa_id" in columns
    assert _scratch(
        old_db, "SELECT surrogate_uid FROM biomedical_concept_surrogate WHERE id=2"
    ) == [(f"{PREFIX}19",)]
    assert _scratch(old_db, "SELECT * FROM global_uid_counter") == []

    # Restore only the patch: undo() would also drop old_db's
    # SOA_BUILDER_DB and point the rerun at the shared test DB.
    monkeypatch.setattr(m0129, "_rebuild_audit_table", rebuild_audit_table)
    m0129_global_bc_surrogates()

    columns = {
        r[1]
        for r in _scratch(old_db, "PRAGMA table_info(biomedical_concept_surrogate)")
    }
    assert "soa_id" not in columns


def test_migration_recovers_from_a_leftover_new_table(old_db):
    # What a failed run of the old m0129 could leave behind.
    _scratch_write(
        old_db,
        ("CREATE TABLE biomedical_concept_surrogate_new (id INTEGER)", ()),
        ("CREATE TABLE biomedical_concept_surrogate_audit_new (id INTEGER)", ()),
    )

    m0129_global_bc_surrogates()

    columns = {
        r[1]
        for r in _scratch(old_db, "PRAGMA table_info(biomedical_concept_surrogate)")
    }
    assert "soa_id" not in columns
    assert "surrogate_uid" in columns


def test_failed_migration_without_collisions_leaves_nothing(old_db, monkeypatch):
    """No uid to renumber means no UPDATE before the CREATE, the path
    where the old code committed the CREATE on its own."""
    from soa_builder.web.migrations import m0129_global_bc_surrogates as m0129

    _scratch_write(
        old_db,
        ("DELETE FROM biomedical_concept_surrogate WHERE id=2", ()),
        ("DELETE FROM activity_surrogate WHERE soa_id=60", ()),
    )

    def _fail(cur):
        raise sqlite3.OperationalError("simulated failure")

    rebuild_audit_table = m0129._rebuild_audit_table
    monkeypatch.setattr(m0129, "_rebuild_audit_table", _fail)
    with pytest.raises(sqlite3.OperationalError):
        m0129_global_bc_surrogates()

    tables = {
        r[0]
        for r in _scratch(old_db, "SELECT name FROM sqlite_master WHERE type='table'")
    }
    assert not {t for t in tables if t.endswith("_new")}

    monkeypatch.setattr(m0129, "_rebuild_audit_table", rebuild_audit_table)
    m0129_global_bc_surrogates()
