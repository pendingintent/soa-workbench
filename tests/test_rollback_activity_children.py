"""Rollback re-inserts activities with new ids; rows keyed on the old
activity id (DSS and CRF assignments) must follow them, and rows for
activities that the rollback removes must not be left orphaned."""

from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.routers._freeze_helpers import (
    _create_freeze,
    _rollback_freeze,
)

client = TestClient(app)


def _create_soa(name: str) -> int:
    r = client.post("/soa", json={"name": name})
    assert r.status_code in (200, 201), r.text
    return r.json()["id"]


def _create_activity(soa_id: int, name: str) -> int:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": name})
    assert r.status_code in (200, 201), r.text
    return r.json()["activity_id"]


def _add_concept(soa_id: int, activity_id: int, code: str) -> None:
    """Put a concept on the activity, as the concept routes do."""
    conn = _connect()
    try:
        (activity_uid,) = conn.execute(
            "SELECT activity_uid FROM activity WHERE id=?", (activity_id,)
        ).fetchone()
        conn.execute(
            "INSERT INTO activity_concept"
            " (soa_id, activity_id, activity_uid, concept_code, concept_title)"
            " VALUES (?,?,?,?,?)",
            (soa_id, activity_id, activity_uid, code, f"Concept {code}"),
        )
        conn.commit()
    finally:
        conn.close()


def _assign(soa_id: int, activity_id: int, title: str, code: str = "C49676") -> None:
    """Give the activity concept ``code`` with a DSS and a CRF
    assignment. An assignment needs its concept on the activity
    (#447, #477)."""
    _add_concept(soa_id, activity_id, code)
    _assign_only(soa_id, activity_id, title, code)


def _assign_only(soa_id: int, activity_id: int, title: str, code: str) -> None:
    """DSS and CRF assignments for ``code``, without the concept."""
    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO activity_concept_dss"
            " (soa_id, activity_id, concept_code, dss_title, dss_href)"
            " VALUES (?,?,?,?,?)",
            (soa_id, activity_id, code, f"DSS {title}", f"/dss/{title}"),
        )
        conn.execute(
            "INSERT INTO activity_concept_crf"
            " (soa_id, activity_id, concept_code, crf_title, crf_href)"
            " VALUES (?,?,?,?,?)",
            (soa_id, activity_id, code, f"CRF {title}", f"/crf/{title}"),
        )
        conn.commit()
    finally:
        conn.close()


def _assignments(soa_id: int, table: str) -> list:
    """(activity name, title) pairs, joined through the live activity."""
    title_col = "dss_title" if table == "activity_concept_dss" else "crf_title"
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            f"SELECT a.name, t.{title_col} FROM {table} t"
            " LEFT JOIN activity a ON a.id = t.activity_id"
            " WHERE t.soa_id=? ORDER BY t.id",
            (soa_id,),
        )
        return cur.fetchall()
    finally:
        conn.close()


def test_dss_and_crf_follow_restored_activity():
    soa_id = _create_soa("Rollback DSS/CRF remap")
    vitals = _create_activity(soa_id, "Vitals")
    _assign(soa_id, vitals, "vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")

    _rollback_freeze(soa_id, freeze_id)

    assert _assignments(soa_id, "activity_concept_dss") == [("Vitals", "DSS vitals")]
    assert _assignments(soa_id, "activity_concept_crf") == [("Vitals", "CRF vitals")]


def test_assignments_survive_repeated_rollback():
    """Live ids drift from the snapshot's after the first rollback."""
    soa_id = _create_soa("Rollback DSS/CRF twice")
    vitals = _create_activity(soa_id, "Vitals")
    _assign(soa_id, vitals, "vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")

    _rollback_freeze(soa_id, freeze_id)
    _rollback_freeze(soa_id, freeze_id)

    assert _assignments(soa_id, "activity_concept_dss") == [("Vitals", "DSS vitals")]
    assert _assignments(soa_id, "activity_concept_crf") == [("Vitals", "CRF vitals")]


def test_assignments_of_removed_activity_are_dropped():
    soa_id = _create_soa("Rollback DSS/CRF orphans")
    _create_activity(soa_id, "Vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")
    labs = _create_activity(soa_id, "Labs")  # added after the freeze
    _assign(soa_id, labs, "labs")

    _rollback_freeze(soa_id, freeze_id)

    assert _assignments(soa_id, "activity_concept_dss") == []
    assert _assignments(soa_id, "activity_concept_crf") == []


# --- Assignments whose concept the rollback removes (#477) -------------


def test_assignments_of_a_concept_added_after_the_freeze_are_dropped():
    soa_id = _create_soa("Rollback drops unmatched assignments")
    vitals = _create_activity(soa_id, "Vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")
    _assign(soa_id, vitals, "bp", code="C25298")  # added after the freeze

    result = _rollback_freeze(soa_id, freeze_id)

    assert _assignments(soa_id, "activity_concept_dss") == []
    assert _assignments(soa_id, "activity_concept_crf") == []
    assert result["concept_assignments_dropped"] == {"dss": 1, "crf": 1}


def test_assignments_whose_concept_is_restored_are_kept():
    soa_id = _create_soa("Rollback keeps matched assignments")
    vitals = _create_activity(soa_id, "Vitals")
    _assign(soa_id, vitals, "vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")
    _assign(soa_id, vitals, "bp", code="C25298")  # added after the freeze

    result = _rollback_freeze(soa_id, freeze_id)

    assert _assignments(soa_id, "activity_concept_dss") == [("Vitals", "DSS vitals")]
    assert _assignments(soa_id, "activity_concept_crf") == [("Vitals", "CRF vitals")]
    assert result["concept_assignments_dropped"] == {"dss": 1, "crf": 1}


def test_readding_the_concept_does_not_bring_back_its_assignment():
    soa_id = _create_soa("Rollback no reattach")
    vitals = _create_activity(soa_id, "Vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")
    _assign(soa_id, vitals, "bp", code="C25298")

    _rollback_freeze(soa_id, freeze_id)
    conn = _connect()
    try:
        ((new_vitals,),) = conn.execute(
            "SELECT id FROM activity WHERE soa_id=?", (soa_id,)
        ).fetchall()
    finally:
        conn.close()
    _add_concept(soa_id, new_vitals, "C25298")

    assert _assignments(soa_id, "activity_concept_dss") == []
    assert _assignments(soa_id, "activity_concept_crf") == []


def test_rollback_reports_no_drops_when_nothing_is_unmatched():
    soa_id = _create_soa("Rollback nothing to drop")
    vitals = _create_activity(soa_id, "Vitals")
    _assign(soa_id, vitals, "vitals")
    freeze_id, _ = _create_freeze(soa_id, "v1")

    result = _rollback_freeze(soa_id, freeze_id)

    assert result["concept_assignments_dropped"] == {"dss": 0, "crf": 0}
