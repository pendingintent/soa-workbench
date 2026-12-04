"""Bundles carry the global BC Surrogates their study uses (#467).

biomedical_concept_surrogate has no soa_id: surrogates are shared by
every study on a workbench. A bundle carries the surrogates its
activity_surrogate rows point at under "bc_surrogates", and import
matches or recreates them, remapping the study's assignments when a
uid has to change. Bundles exported before #467 carry the surrogates
as study rows under "biomedical_concept_surrogate".
"""

import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.routers import soa_bundle
from soa_builder.web.routers._freeze_helpers.capture import _capture_bc_surrogates

client = TestClient(app)

PREFIX = "BiomedicalConceptSurrogate_"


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


def _unique(base: str) -> str:
    """Surrogates are matched on import across the shared test DB."""
    return f"{base} {uuid.uuid4().hex[:8]}"


def _new_surrogate(name: str, **fields) -> dict:
    r = client.post("/bc-surrogates", json={"name": name, **fields})
    assert r.status_code == 200, r.text
    return r.json()


def _study_using(*surrogates: dict) -> int:
    soa_id = client.post("/soa", json={"name": _unique("Bundled")}).json()["id"]
    r = client.post(f"/soa/{soa_id}/activities", json={"name": "Assessment"})
    activity_id = r.json()["activity_id"]
    for surrogate in surrogates:
        r = client.post(
            f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate['id']}"
        )
        assert r.status_code == 200, r.text
    return soa_id


def _assigned_uids(soa_id: int) -> list:
    return [
        r[0]
        for r in _query(
            "SELECT surrogate_uid FROM activity_surrogate WHERE soa_id=? ORDER BY id",
            (soa_id,),
        )
    ]


def _definition(uid: str) -> list:
    return _query(
        "SELECT name, label, description, reference"
        " FROM biomedical_concept_surrogate WHERE surrogate_uid=?",
        (uid,),
    )


def test_export_carries_only_the_surrogates_the_study_uses():
    used = _new_surrogate(_unique("Used"), label="U", reference="https://x")
    _new_surrogate(_unique("Unused"))
    soa_id = _study_using(used)

    bundle = soa_bundle._export_soa_bundle(soa_id)

    assert "biomedical_concept_surrogate" not in bundle
    assert bundle["bc_surrogates"] == [
        {
            "surrogate_uid": used["surrogate_uid"],
            "name": used["name"],
            "label": "U",
            "description": None,
            "reference": "https://x",
            "concept_group_uid": None,
        }
    ]


def test_import_on_the_same_workbench_reuses_the_surrogate():
    surrogate = _new_surrogate(_unique("Same"))
    bundle = soa_bundle._export_soa_bundle(_study_using(surrogate))
    count = _query("SELECT COUNT(*) FROM biomedical_concept_surrogate")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _assigned_uids(new_soa) == [surrogate["surrogate_uid"]]
    assert _query("SELECT COUNT(*) FROM biomedical_concept_surrogate") == count


def test_a_surrogate_with_the_same_content_is_reused_under_its_uid():
    surrogate = _new_surrogate(_unique("Content"), label="L")
    bundle = soa_bundle._export_soa_bundle(_study_using(surrogate))
    foreign_uid = f"{PREFIX}{800000 + uuid.uuid4().int % 90000}"
    bundle["bc_surrogates"][0]["surrogate_uid"] = foreign_uid
    for row in bundle["activity_surrogate"]:
        row["surrogate_uid"] = foreign_uid

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _assigned_uids(new_soa) == [surrogate["surrogate_uid"]]
    assert _definition(foreign_uid) == []


def test_an_unused_bundle_uid_is_created_as_is():
    name = _unique("Travelled")
    surrogate = _new_surrogate(name, description="D")
    bundle = soa_bundle._export_soa_bundle(_study_using(surrogate))
    client.delete(f"/bc-surrogates/{surrogate['id']}")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _assigned_uids(new_soa) == [surrogate["surrogate_uid"]]
    assert _definition(surrogate["surrogate_uid"]) == [(name, None, "D", None)]
    issued = _new_surrogate(_unique("Next"))["surrogate_uid"]
    assert int(issued[len(PREFIX) :]) > int(surrogate["surrogate_uid"][len(PREFIX) :])


def test_a_uid_naming_another_surrogate_here_is_renumbered():
    here = _new_surrogate(_unique("Here"))
    bundle = soa_bundle._export_soa_bundle(_study_using(here))
    theirs = _unique("Theirs")
    bundle["bc_surrogates"][0]["name"] = theirs

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    (new_uid,) = _assigned_uids(new_soa)
    assert new_uid != here["surrogate_uid"]
    assert _definition(new_uid) == [(theirs, None, None, None)]
    assert _definition(here["surrogate_uid"])[0][0] == here["name"]


def test_reimporting_does_not_pile_up_copies():
    here = _new_surrogate(_unique("Here"))
    bundle = soa_bundle._export_soa_bundle(_study_using(here))
    bundle["bc_surrogates"][0]["name"] = _unique("Theirs")

    first = _assigned_uids(soa_bundle._import_soa_bundle(bundle)["soa_id"])
    second = _assigned_uids(soa_bundle._import_soa_bundle(bundle)["soa_id"])

    assert first == second


def test_a_bundle_from_before_467_still_imports():
    name = _unique("Legacy")
    uid = f"{PREFIX}{700000 + uuid.uuid4().int % 90000}"
    soa_id = _study_using()
    bundle = soa_bundle._export_soa_bundle(soa_id)
    bundle.pop("bc_surrogates")
    (activity,) = bundle["activity"]
    bundle["biomedical_concept_surrogate"] = [
        {
            "id": 41,
            "soa_id": soa_id,
            "surrogate_uid": uid,
            "name": name,
            "label": "Old",
            "description": None,
            "reference": None,
            "concept_group_uid": None,
        }
    ]
    bundle["activity_surrogate"] = [
        {
            "id": 7,
            "soa_id": soa_id,
            "activity_uid": activity["activity_uid"],
            "surrogate_uid": uid,
            "concept_group_uid": None,
        }
    ]

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _assigned_uids(new_soa) == [uid]
    assert _definition(uid) == [(name, "Old", None, None)]


@pytest.mark.parametrize("group_source", ["bundle", "here"])
def test_member_group_uid_follows_the_imported_group(group_source):
    group = client.post("/concept-groups", json={"name": _unique("Group")}).json()
    surrogate = _new_surrogate(_unique("Member"))
    client.post(
        f"/ui/concept-groups/{group['id']}/surrogates/add",
        data={"surrogate_id": surrogate["id"]},
        follow_redirects=False,
    )
    bundle = soa_bundle._export_soa_bundle(_study_using(surrogate))
    assert bundle["bc_surrogates"][0]["concept_group_uid"] == group["concept_group_uid"]
    assert [g["concept_group_uid"] for g in bundle["concept_groups"]] == [
        group["concept_group_uid"]
    ]
    if group_source == "bundle":
        # Another workbench: the surrogate is new there.
        client.delete(f"/bc-surrogates/{surrogate['id']}")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    (uid,) = _assigned_uids(new_soa)
    assert _query(
        "SELECT concept_group_uid FROM biomedical_concept_surrogate"
        " WHERE surrogate_uid=?",
        (uid,),
    ) == [(group["concept_group_uid"],)]


def test_freeze_captures_the_surrogates_the_study_uses():
    used = _new_surrogate(_unique("Frozen"), label="F")
    _new_surrogate(_unique("Not frozen"))
    soa_id = _study_using(used)

    conn = _connect()
    try:
        captured = _capture_bc_surrogates(conn.cursor(), soa_id)
    finally:
        conn.close()

    assert captured == [
        {
            "surrogate_uid": used["surrogate_uid"],
            "name": used["name"],
            "label": "F",
            "description": None,
            "reference": None,
        }
    ]
    _exec("DELETE FROM activity_surrogate WHERE soa_id=?", (soa_id,))
