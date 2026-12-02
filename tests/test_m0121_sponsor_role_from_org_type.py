"""m0121: give a sponsor StudyRole to studies that only typed their
sponsor organization.

v1.8.0 identifies the sponsor by the StudyRole coded C70793 (DDF00172,
DDF00201/00202), no longer by an organization typed C70793. A study
saved before that, with a sponsor-typed organization and no sponsor
role, would lose its sponsor identifier scope, SDTM STUDYID and TS
SPONSOR. The migration adds the sponsor role pointing at that
organization, so those keep resolving.
"""

import json

from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0121_sponsor_role_from_org_type import (
    m0121_sponsor_role_from_org_type,
)
from soa_builder.web.utils import SPONSOR_ROLE_CODE, sponsor_org_uid

client = TestClient(app)


def _new_soa(name: str) -> int:
    return client.post("/soa", json={"name": name}).json()["id"]


def _exec(sql: str, args=()) -> None:
    conn = _connect()
    try:
        conn.execute(sql, args)
        conn.commit()
    finally:
        conn.close()


def _org(soa_id: int, n: int, type_code: str) -> str:
    code_uid = f"Code_{500 + n}"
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


def _sponsor_roles(soa_id: int) -> list:
    conn = _connect()
    try:
        return conn.execute(
            "SELECT r.role_uid, r.name, r.organization_ids, c.code, c.decode"
            " FROM role r JOIN code c"
            " ON c.code_uid = r.code_uid AND c.soa_id = r.soa_id"
            " WHERE r.soa_id=? AND c.code=?",
            (soa_id, SPONSOR_ROLE_CODE),
        ).fetchall()
    finally:
        conn.close()


def _sponsor(soa_id: int) -> str:
    conn = _connect()
    try:
        return sponsor_org_uid(conn.cursor(), soa_id)
    finally:
        conn.close()


def test_adds_sponsor_role_for_sponsor_typed_organization():
    soa_id = _new_soa("m0121 typed sponsor")
    _org(soa_id, 1, "C54149")  # some other type
    sponsor = _org(soa_id, 2, SPONSOR_ROLE_CODE)
    assert _sponsor(soa_id) == ""

    m0121_sponsor_role_from_org_type()

    ((role_uid, name, org_ids, code, decode),) = _sponsor_roles(soa_id)
    assert role_uid.startswith("StudyRole_")
    assert name == "Sponsor"
    assert json.loads(org_ids) == [sponsor]
    assert decode == f"Type {SPONSOR_ROLE_CODE}"
    assert _sponsor(soa_id) == sponsor

    conn = _connect()
    try:
        audits = conn.execute(
            "SELECT action FROM role_audit WHERE soa_id=?", (soa_id,)
        ).fetchall()
    finally:
        conn.close()
    assert audits == [("create",)]


def test_is_idempotent():
    soa_id = _new_soa("m0121 rerun")
    _org(soa_id, 1, SPONSOR_ROLE_CODE)

    m0121_sponsor_role_from_org_type()
    m0121_sponsor_role_from_org_type()

    assert len(_sponsor_roles(soa_id)) == 1


def test_leaves_study_with_a_sponsor_role_alone():
    soa_id = _new_soa("m0121 has role")
    _org(soa_id, 1, SPONSOR_ROLE_CODE)
    other = _org(soa_id, 2, "C54149")
    resp = client.post(
        f"/soa/{soa_id}/roles",
        json={
            "name": "Study sponsor",
            "type_concept_id": SPONSOR_ROLE_CODE,
            "type_preferred_term": "Sponsor",
            "organization_ids": [other],
        },
    )
    assert resp.status_code in (200, 201), resp.text

    m0121_sponsor_role_from_org_type()

    ((_uid, name, org_ids, _code, _decode),) = _sponsor_roles(soa_id)
    assert name == "Study sponsor"
    assert json.loads(org_ids) == [other]


def test_skips_study_with_two_sponsor_typed_organizations():
    soa_id = _new_soa("m0121 ambiguous")
    _org(soa_id, 1, SPONSOR_ROLE_CODE)
    _org(soa_id, 2, SPONSOR_ROLE_CODE)

    m0121_sponsor_role_from_org_type()

    assert _sponsor_roles(soa_id) == []


# --- Bundle import ------------------------------------------------------


def test_imported_older_bundle_gets_its_sponsor_role():
    """m0121 runs once; a bundle exported before v1.8.0 and imported
    later must get the sponsor role the migration gives stored
    studies."""
    from soa_builder.web.routers import soa_bundle

    soa_id = _new_soa("Bundle typed sponsor")
    sponsor = _org(soa_id, 1, SPONSOR_ROLE_CODE)
    bundle = soa_bundle._export_soa_bundle(soa_id)
    assert not bundle.get("role")

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert _sponsor(new_soa) == sponsor
    assert len(_sponsor_roles(new_soa)) == 1


def test_imported_bundle_with_sponsor_role_gets_no_second_one():
    from soa_builder.web.routers import soa_bundle

    soa_id = _new_soa("Bundle with sponsor role")
    sponsor = _org(soa_id, 1, SPONSOR_ROLE_CODE)
    m0121_sponsor_role_from_org_type()
    bundle = soa_bundle._export_soa_bundle(soa_id)

    new_soa = soa_bundle._import_soa_bundle(bundle)["soa_id"]

    assert len(_sponsor_roles(new_soa)) == 1
    assert _sponsor(new_soa) == sponsor
