"""Bundles carry the concept groups their study refers to.

concept_group and concept_group_concept have no soa_id: groups are
shared across the workbench and custom ones are numbered across it
(ConceptGroup_N). Study rows (activity_concept, activity_surrogate,
activity_grouping_extension) and the global surrogates point at them
by concept_group_uid. A bundle used to carry those pointers but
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
    # A study row pointing at the group: a surrogate the group put on
    # an activity.
    _exec(
        "INSERT INTO activity_surrogate"
        " (soa_id, activity_uid, surrogate_uid, concept_group_uid)"
        " VALUES (?, 'Activity_1', 'BiomedicalConceptSurrogate_1', ?)",
        (soa_id, group_uid),
    )
    return soa_id


def _imported_group_uid(new_soa_id: int) -> str:
    ((uid,),) = _query(
        "SELECT concept_group_uid FROM activity_surrogate WHERE soa_id=?",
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


def _unique_name(base: str) -> str:
    """Group names are matched on import across the shared test DB."""
    return f"{base} {uuid.uuid4().hex[:8]}"


def _unique_uid() -> str:
    return f"ConceptGroup_{900000 + uuid.uuid4().int % 90000}"


def test_export_carries_referenced_groups_and_their_concepts():
    uid = _unique_uid()
    name = _unique_name("Vital signs")
    _group(uid, name, ["C25298", "C25206"])
    soa_id = _study_using(uid)

    bundle = soa_bundle._export_soa_bundle(soa_id)

    (group,) = bundle["concept_groups"]
    assert group["concept_group_uid"] == uid
    assert group["name"] == name
    assert sorted(c["concept_code"] for c in group["concepts"]) == [
        "C25206",
        "C25298",
    ]


def test_import_on_same_workbench_reuses_the_group():
    uid = _unique_uid()
    _group(uid, _unique_name("Vital signs"), ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert (
        len(_query("SELECT 1 FROM concept_group WHERE concept_group_uid=?", (uid,)))
        == 1
    )


def test_import_on_another_workbench_recreates_the_group():
    uid = _unique_uid()
    _group(uid, _unique_name("Vital signs"), ["C25298", "C25206"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    # The target workbench has never seen this group, nor any study
    # that refers to it.
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM activity_surrogate WHERE concept_group_uid=?", (uid,))

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert _concepts(uid) == ["C25206", "C25298"]


def test_import_never_points_at_an_unrelated_group_with_the_same_uid():
    uid = _unique_uid()
    _group(uid, _unique_name("Vital signs"), ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    # On the target workbench that number belongs to another group.
    _group(uid, _unique_name("Hematology"), ["C51948"])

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
    _group(uid, _unique_name("Vital signs"), ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    bundle.pop("concept_groups")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid


def _groups_named(name: str) -> list:
    return [
        r[0]
        for r in _query(
            "SELECT concept_group_uid FROM concept_group WHERE name=?", (name,)
        )
    ]


def test_reimporting_a_bundle_does_not_pile_up_duplicate_groups():
    """The bundle's uid belongs to a different group here, so the first
    import creates a new group; later imports must reuse it."""
    uid = _unique_uid()
    name = f"Vital signs {uuid.uuid4().hex[:6]}"
    _group(uid, name, ["C25298"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    _group(uid, f"Hematology {uuid.uuid4().hex[:6]}", ["C51948"])

    first = soa_bundle._import_soa_bundle(bundle)["soa_id"]
    second = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(first) == _imported_group_uid(second)
    assert len(_groups_named(name)) == 1


def test_import_does_not_revive_a_deleted_groups_uid():
    """Deleting a custom group leaves its uid on study rows here. An
    imported group must not take that uid, or those rows would start
    pointing at it."""
    uid = _unique_uid()
    _group(uid, _unique_name("Local group"), ["C25298"])
    local_soa = _study_using(uid)
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    # A bundle from another workbench whose own group has that number.
    _group(uid, _unique_name("Foreign group"), ["C51948"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    _exec(
        "DELETE FROM activity_surrogate WHERE concept_group_uid=? AND soa_id<>?",
        (uid, local_soa),
    )

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    new_uid = _imported_group_uid(new_soa)
    assert new_uid != uid
    assert _concepts(new_uid) == ["C51948"]
    assert _query("SELECT 1 FROM concept_group WHERE concept_group_uid=?", (uid,)) == []


def test_fresh_uid_for_an_imported_group_skips_referenced_uids():
    """When the bundled uid is refused because study rows here still
    use it, the replacement uid must not be that same number again."""
    ((top,),) = _query(
        "SELECT COALESCE(MAX(CAST(SUBSTR(concept_group_uid, 14) AS INTEGER)), 0)"
        " FROM concept_group WHERE concept_group_uid LIKE 'ConceptGroup_%'"
    )
    uid = f"ConceptGroup_{top + 1}"
    # A bundle from another workbench whose own group has that number.
    _group(uid, _unique_name("Foreign group"), ["C51948"])
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    # Here, a study still refers to a deleted group with that number.
    _exec("DELETE FROM activity_surrogate WHERE concept_group_uid=?", (uid,))
    _study_using(uid)

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    new_uid = _imported_group_uid(new_soa)
    assert new_uid != uid
    assert _concepts(new_uid) == ["C51948"]


def test_withdrawn_cdisc_group_stays_withdrawn_on_another_workbench():
    """A CDISC group withdrawn upstream (#455) is still withdrawn when
    its study is imported where the group doesn't exist."""
    uid = f"cdisc:S{uuid.uuid4().hex[:6]}:V1"
    _group(uid, "Withdrawn group", ["C25298"], source="cdisc")
    _exec(
        "UPDATE concept_group SET withdrawn_at='2026-12-01T00:00:00+00:00'"
        " WHERE concept_group_uid=?",
        (uid,),
    )
    bundle = soa_bundle._export_soa_bundle(_study_using(uid))
    (exported,) = [g for g in bundle["concept_groups"] if g["concept_group_uid"] == uid]
    assert exported["withdrawn_at"] == "2026-12-01T00:00:00+00:00"
    _exec("DELETE FROM concept_group_concept WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
    _exec("DELETE FROM activity_surrogate WHERE concept_group_uid=?", (uid,))

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _imported_group_uid(new_soa) == uid
    assert _query(
        "SELECT withdrawn_at FROM concept_group WHERE concept_group_uid=?", (uid,)
    ) == [("2026-12-01T00:00:00+00:00",)]
