"""m0130: scope legacy unscoped study identifiers to the sponsor.

Before v1.8.0 the identifier form defaulted the scope to "— none —",
so stored rows (and older bundles) can hold an empty scope_org_uid.
The v1.8.0 USDM export emits stored rows as-is, so such a row would
export with scopeId "" next to a derived sponsor identifier. The
migration gives the first unscoped row the sponsor organization, as
the pre-v1.8.0 export did at output time (issue #473).
"""

import logging

from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0121_sponsor_role_from_org_type import (
    m0121_sponsor_role_from_org_type,
)
from soa_builder.web.migrations.m0130_scope_unscoped_study_identifiers import (
    m0130_scope_unscoped_study_identifiers,
)
from soa_builder.web.utils import SPONSOR_ROLE_CODE
from usdm.generate_study_identifiers import build_usdm_study_identifiers

client = TestClient(app)


def _new_soa(name: str, study_id: str = "") -> int:
    soa_id = client.post("/soa", json={"name": name}).json()["id"]
    if study_id:
        _exec("UPDATE soa SET study_id=? WHERE id=?", (study_id, soa_id))
    return soa_id


def _exec(sql: str, args=()) -> None:
    conn = _connect()
    try:
        conn.execute(sql, args)
        conn.commit()
    finally:
        conn.close()


def _org(soa_id: int, n: int, type_code: str) -> str:
    code_uid = f"Code_{600 + n}"
    _exec(
        "INSERT INTO code (soa_id, code_uid, code, decode, code_system,"
        " code_system_version) VALUES (?, ?, ?, ?, 'http://www.cdisc.org',"
        " '2026-03-27')",
        (soa_id, code_uid, type_code, f"Type {type_code}"),
    )
    org_uid = f"Organization_{n}"
    _exec(
        "INSERT INTO organization (soa_id, organization_uid, name,"
        " identifier, identifier_scheme, type_code_uid, order_index)"
        " VALUES (?, ?, ?, 'ID', 'DUNS', ?, ?)",
        (soa_id, org_uid, f"Org {n}", code_uid, n),
    )
    return org_uid


def _with_sponsor(soa_id: int) -> str:
    """Give the study a sponsor organization and sponsor role."""
    sponsor = _org(soa_id, 1, SPONSOR_ROLE_CODE)
    m0121_sponsor_role_from_org_type()
    return sponsor


def _identifier(soa_id: int, n: int, text: str, scope: str = "") -> None:
    """Insert a row as the pre-v1.8.0 form could store it."""
    _exec(
        "INSERT INTO study_identifier (soa_id, study_identifier_uid, text,"
        " scope_org_uid, order_index) VALUES (?, ?, ?, ?, ?)",
        (soa_id, f"StudyIdentifier_{n}", text, scope, n),
    )


def _scopes(soa_id: int) -> list:
    conn = _connect()
    try:
        return conn.execute(
            "SELECT study_identifier_uid, scope_org_uid FROM study_identifier"
            " WHERE soa_id=? ORDER BY order_index, id",
            (soa_id,),
        ).fetchall()
    finally:
        conn.close()


def _audit_actions(soa_id: int) -> list:
    conn = _connect()
    try:
        return conn.execute(
            "SELECT action FROM study_identifier_audit WHERE soa_id=?",
            (soa_id,),
        ).fetchall()
    finally:
        conn.close()


def test_scopes_single_unscoped_identifier_to_sponsor():
    soa_id = _new_soa("m0130 one unscoped", study_id="ABC-123")
    sponsor = _with_sponsor(soa_id)
    _identifier(soa_id, 1, "ABC-123")

    m0130_scope_unscoped_study_identifiers()

    assert _scopes(soa_id) == [("StudyIdentifier_1", sponsor)]
    exported = build_usdm_study_identifiers(soa_id)
    assert [(si["id"], si["text"], si["scopeId"]) for si in exported] == [
        ("StudyIdentifier_1", "ABC-123", sponsor)
    ]


def test_writes_an_update_audit_row():
    soa_id = _new_soa("m0130 audit")
    _with_sponsor(soa_id)
    _identifier(soa_id, 1, "ABC-123")

    m0130_scope_unscoped_study_identifiers()

    assert _audit_actions(soa_id) == [("update",)]


def test_scopes_only_the_first_of_several_unscoped_identifiers(caplog):
    soa_id = _new_soa("m0130 two unscoped")
    sponsor = _with_sponsor(soa_id)
    _identifier(soa_id, 1, "ABC-123")
    _identifier(soa_id, 2, "NCT0000001")

    with caplog.at_level(logging.WARNING):
        m0130_scope_unscoped_study_identifiers()

    assert _scopes(soa_id) == [
        ("StudyIdentifier_1", sponsor),
        ("StudyIdentifier_2", ""),
    ]
    assert "StudyIdentifier_2" in caplog.text


def test_leaves_study_with_a_sponsor_identifier_alone():
    soa_id = _new_soa("m0130 has sponsor identifier")
    sponsor = _with_sponsor(soa_id)
    _identifier(soa_id, 1, "ABC-123", scope=sponsor)
    _identifier(soa_id, 2, "NCT0000001")

    m0130_scope_unscoped_study_identifiers()

    assert _scopes(soa_id) == [
        ("StudyIdentifier_1", sponsor),
        ("StudyIdentifier_2", ""),
    ]
    assert _audit_actions(soa_id) == []


def test_leaves_study_without_a_sponsor_alone(caplog):
    soa_id = _new_soa("m0130 no sponsor")
    _org(soa_id, 1, "C54149")  # not a sponsor
    _identifier(soa_id, 1, "ABC-123")

    with caplog.at_level(logging.WARNING):
        m0130_scope_unscoped_study_identifiers()

    assert _scopes(soa_id) == [("StudyIdentifier_1", "")]
    assert f"SOA {soa_id}" in caplog.text


def test_is_idempotent():
    soa_id = _new_soa("m0130 rerun")
    sponsor = _with_sponsor(soa_id)
    _identifier(soa_id, 1, "ABC-123")
    _identifier(soa_id, 2, "NCT0000001")

    m0130_scope_unscoped_study_identifiers()
    m0130_scope_unscoped_study_identifiers()

    assert _scopes(soa_id) == [
        ("StudyIdentifier_1", sponsor),
        ("StudyIdentifier_2", ""),
    ]
    assert _audit_actions(soa_id) == [("update",)]


# --- Bundle import ------------------------------------------------------


def test_imported_older_bundle_gets_its_identifier_scoped():
    """m0130 runs once; a pre-v1.8.0 bundle (sponsor typed but no
    sponsor role, identifier unscoped) imported later must get both
    the sponsor role (m0121 path) and the identifier scope."""
    from soa_builder.web.routers import soa_bundle

    soa_id = _new_soa("Bundle unscoped identifier")
    sponsor = _org(soa_id, 1, SPONSOR_ROLE_CODE)
    _identifier(soa_id, 1, "ABC-123")
    bundle = soa_bundle._export_soa_bundle(soa_id)
    assert not bundle.get("role")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _scopes(new_soa) == [("StudyIdentifier_1", sponsor)]
    assert _audit_actions(new_soa) == [("update",)]
