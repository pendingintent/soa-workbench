"""Concept group uids are never reissued (issue #437).

Custom groups are numbered across the workbench (ConceptGroup_N).
Study rows point at a group by uid, in activity_concept,
activity_surrogate, biomedical_concept_surrogate and
activity_grouping_extension. Numbering used to be the highest
existing group plus one, so deleting the newest group and creating
another reissued its uid, and study rows the delete left behind then
pointed at the new group.

Now a workbench-wide counter (global_uid_counter) hands out the
numbers and skips any number a study row still uses, and deleting a
group removes every study reference to it.
"""

import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0123_global_uid_counter import (
    m0123_global_uid_counter,
)

client = TestClient(app)

PREFIX = "ConceptGroup_"
REF_TABLES = (
    "activity_concept",
    "activity_surrogate",
    "biomedical_concept_surrogate",
    "activity_grouping_extension",
)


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


def _number(uid: str) -> int:
    assert uid.startswith(PREFIX), uid
    return int(uid[len(PREFIX) :])


def _create_api(name: str) -> tuple:
    r = client.post("/concept-groups", json={"name": name})
    assert r.status_code == 200, r.text
    return r.json()["id"], r.json()["concept_group_uid"]


def _create_ui(name: str) -> tuple:
    r = client.post(
        "/ui/concept-groups/create", data={"name": name}, follow_redirects=False
    )
    assert r.status_code == 303, r.text
    ((group_id, uid),) = _query(
        "SELECT id, concept_group_uid FROM concept_group WHERE name=?", (name,)
    )
    return group_id, uid


def _delete_api(group_id: int) -> None:
    r = client.delete(f"/concept-groups/{group_id}")
    assert r.status_code == 200, r.text


def _delete_ui(group_id: int) -> None:
    r = client.post(f"/ui/concept-groups/{group_id}/delete", follow_redirects=False)
    assert r.status_code == 303, r.text


def _unique(label: str) -> str:
    return f"{label} {uuid.uuid4().hex[:8]}"


def _new_soa() -> int:
    r = client.post(
        "/soa",
        json={"name": "Group uids", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"},
    )
    assert r.status_code == 200, r.text
    return r.json()["id"]


def _new_activity(soa_id: int, name: str) -> tuple:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": name})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    ((activity_uid,),) = _query(
        "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
    )
    return activity_id, activity_uid


@pytest.mark.parametrize(
    "create, delete",
    [(_create_api, _delete_api), (_create_ui, _delete_ui)],
    ids=["api", "ui"],
)
def test_deleting_newest_group_does_not_free_its_uid(create, delete):
    group_id, uid = create(_unique("Newest"))
    delete(group_id)

    _, new_uid = create(_unique("After delete"))

    assert new_uid != uid
    assert _number(new_uid) > _number(uid)


def _reference(table: str, soa_id: int, group_uid: str) -> None:
    """A study row in table that points at group_uid."""
    tag = uuid.uuid4().hex[:8]
    if table == "activity_concept":
        _exec(
            "INSERT INTO activity_concept (soa_id, activity_uid, concept_uid,"
            " concept_code, concept_group_uid) VALUES (?,?,?,?,?)",
            (soa_id, f"Activity_{tag}", f"BC_{tag}", "C0", group_uid),
        )
    elif table == "activity_surrogate":
        _exec(
            "INSERT INTO activity_surrogate (soa_id, activity_uid,"
            " surrogate_uid, concept_group_uid) VALUES (?,?,?,?)",
            (soa_id, f"Activity_{tag}", f"BCS_{tag}", group_uid),
        )
    elif table == "biomedical_concept_surrogate":
        _exec(
            "INSERT INTO biomedical_concept_surrogate (soa_id, surrogate_uid,"
            " name, concept_group_uid) VALUES (?,?,?,?)",
            (soa_id, f"BCS_{tag}", "Surrogate", group_uid),
        )
    else:
        _exec(
            "INSERT INTO activity_grouping_extension (soa_id, activity_uid,"
            " concept_group_uid) VALUES (?,?,?)",
            (soa_id, f"Activity_{tag}", group_uid),
        )


@pytest.mark.parametrize("table", REF_TABLES)
def test_uid_a_study_row_uses_is_never_issued(table):
    soa_id = _new_soa()
    _, probe = _create_api(_unique("Probe"))
    taken = f"{PREFIX}{_number(probe) + 1}"
    _reference(table, soa_id, taken)

    _, new_uid = _create_api(_unique("Next"))

    assert new_uid != taken
    assert _number(new_uid) > _number(taken)


def _remaining_refs(group_uid: str) -> dict:
    return {
        table: _query(
            f"SELECT COUNT(*) FROM {table} WHERE concept_group_uid=?", (group_uid,)
        )[0][0]
        for table in REF_TABLES
    }


@pytest.mark.parametrize("delete", [_delete_api, _delete_ui], ids=["api", "ui"])
def test_delete_removes_every_study_reference(delete):
    soa_id = _new_soa()
    activity_id, activity_uid = _new_activity(soa_id, "Grouped")
    group_id, group_uid = _create_api(_unique("Referenced"))
    _exec(
        "INSERT INTO concept_group_concept"
        " (concept_group_uid, concept_code, concept_title) VALUES (?,?,?)",
        (group_uid, "C437", "Concept C437"),
    )
    surrogate_uid = f"BCS_{uuid.uuid4().hex[:8]}"
    _exec(
        "INSERT INTO biomedical_concept_surrogate (soa_id, surrogate_uid,"
        " name, concept_group_uid) VALUES (?,?,?,?)",
        (soa_id, surrogate_uid, "Kept surrogate", group_uid),
    )
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{group_id}")
    assert r.status_code == 200, r.text
    _exec(
        "INSERT INTO activity_grouping_extension (soa_id, activity_uid,"
        " concept_group_uid) VALUES (?,?,?)",
        (soa_id, activity_uid, group_uid),
    )
    assert all(_remaining_refs(group_uid).values())

    delete(group_id)

    assert _remaining_refs(group_uid) == dict.fromkeys(REF_TABLES, 0)
    # The surrogate itself stays in the study, no longer in a group.
    assert _query(
        "SELECT concept_group_uid FROM biomedical_concept_surrogate"
        " WHERE soa_id=? AND surrogate_uid=?",
        (soa_id, surrogate_uid),
    ) == [(None,)]


def test_new_group_does_not_inherit_a_deleted_groups_surrogates():
    soa_id = _new_soa()
    group_id, group_uid = _create_api(_unique("Old"))
    _exec(
        "INSERT INTO biomedical_concept_surrogate (soa_id, surrogate_uid,"
        " name, concept_group_uid) VALUES (?,?,?,?)",
        (soa_id, f"BCS_{uuid.uuid4().hex[:8]}", "Old member", group_uid),
    )
    _delete_api(group_id)

    new_id, _ = _create_api(_unique("New"))
    activity_id, activity_uid = _new_activity(soa_id, "Fresh")
    r = client.post(f"/soa/{soa_id}/activities/{activity_id}/concept-groups/{new_id}")
    assert r.status_code == 200, r.text

    assert (
        _query(
            "SELECT COUNT(*) FROM activity_surrogate WHERE soa_id=? AND activity_uid=?",
            (soa_id, activity_uid),
        )[0][0]
        == 0
    )


def test_migration_creates_counter_table_and_is_idempotent():
    m0123_global_uid_counter()
    m0123_global_uid_counter()

    columns = {row[1]: row for row in _query("PRAGMA table_info(global_uid_counter)")}
    assert set(columns) == {"prefix", "next_n"}
    assert columns["prefix"][5] == 1  # primary key
