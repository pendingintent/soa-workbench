"""Bundles carry the concept groups their study refers to.

concept_group and concept_group_concept have no soa_id: groups are
shared across the workbench and custom ones are numbered across it
(ConceptGroup_N). Study rows (activity_concept, activity_surrogate,
biomedical_concept_surrogate, activity_grouping_extension) point at
them by concept_group_uid. A bundle used to carry those pointers but
not the groups, so on another workbench the grouping was lost or,
worse, pointed at an unrelated group with the same number.
"""

import uuid

from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.routers import soa_bundle

client = TestClient(app)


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


def _group(uid: str, name: str, codes: list, source: str = "custom") -> None:
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    _exec(
        "INSERT INTO concept_group (concept_group_uid, name, source) VALUES (?, ?, ?)",
        (uid, name, source),
    )
    for code in codes:
        _exec(
            "INSERT INTO concept_group_concept"
            " (concept_group_uid, concept_code, concept_title) VALUES (?, ?, ?)",
            (uid, code, f"Title {code}"),
        )


def _study_using(group_uid: str) -> int:
    soa_id = client.post(
        "/soa",
        json={"name": "Grouped", "study_id": f"TEST-{uuid.uuid4().hex[:12]}"},
    ).json()["id"]
    _exec(
        "INSERT INTO biomedical_concept_surrogate"
        " (soa_id, surrogate_uid, name, concept_group_uid)"
        " VALUES (?, 'BiomedicalConceptSurrogate_1', 'Vitals', ?)",
        (soa_id, group_uid),
    )
    return soa_id


def _imported_group_uid(new_soa_id: int) -> str:
    ((uid,),) = _query(
        "SELECT concept_group_uid FROM biomedical_concept_surrogate WHERE soa_id=?",
        (new_soa_id,),
    )
    return uid


def _concepts(uid: str) -> list:
    return sorted(
        r[0]
        for r in _query(
            "SELECT concept_code FROM concept_group_concept WHERE concept_group_uid=?",
            (uid,),
        )
    )


def _unique_uid() -> str:
    return f"ConceptGroup_{900000 + uuid.uuid4().int % 90000}"


def test_export_carries_referenced_groups_and_their_concepts():
    uid = _unique_uid()
    _group(uid, "Vital signs", ["C25298", "C25206"])
    soa_id = _study_using(uid)

    bundle = soa_bundle._export_soa_bundle(soa_id)

    (group,) = bundle["concept_groups"]
    assert group["concept_group_uid"] == uid
    assert group["name"] == "Vital signs"
    assert sorted(c["concept_code"] for c in group["concepts"]) == [
        "C25206",
        "C25298",
    ]


def test_import_on_same_workbench_reuses_the_group():
    uid = _unique_uid()
    _group(uid, "Vital signs", ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert (
        len(_query("SELECT 1 FROM concept_group WHERE concept_group_uid=?", (uid,)))
        == 1
    )


def test_import_on_another_workbench_recreates_the_group():
    uid = _unique_uid()
    _group(uid, "Vital signs", ["C25298", "C25206"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    # The target workbench has never seen this group.
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert _concepts(uid) == ["C25206", "C25298"]


def test_import_never_points_at_an_unrelated_group_with_the_same_uid():
    uid = _unique_uid()
    _group(uid, "Vital signs", ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    # On the target workbench that number belongs to another group.
    _group(uid, "Hematology", ["C51948"])

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    new_uid = _imported_group_uid(new_soa)
    assert new_uid != uid
    assert new_uid.startswith("ConceptGroup_")
    assert _concepts(new_uid) == ["C25298"]
    assert _concepts(uid) == ["C51948"]


def test_cdisc_group_is_matched_by_its_cdisc_uid():
    uid = f"cdisc:S{uuid.uuid4().hex[:6]}:V1"
    _group(uid, "CDISC group", ["C25298"], source="cdisc")
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    # The next CDISC sync changed the group's concepts.
    _group(uid, "CDISC group", ["C25298", "C25206"], source="cdisc")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert _concepts(uid) == ["C25206", "C25298"]


def test_older_bundle_without_groups_imports_unchanged():
    uid = _unique_uid()
    _group(uid, "Vital signs", ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    bundle.pop("concept_groups")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
