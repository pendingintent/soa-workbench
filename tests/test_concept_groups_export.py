"""Custom Concept Groups CSV export (issue #453).

The curation team receives one row per (group, member): the group's
Biomedical Concepts and its BC Surrogates. CDISC-synced groups are
not exported, and a group with no members still gets a row. BC
Surrogates are global (#467), so a surrogate row lists the studies
that assign it (used_in_soas).
"""

import csv
import io
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect

client = TestClient(app)

EXPORT_URL = "/ui/concept-groups/export/csv"
HEADER = [
    "group_uid",
    "group_name",
    "group_label",
    "group_description",
    "member_type",
    "member_code",
    "member_name",
    "member_label",
    "used_in_soas",
]
TITLES = {"C453A": "Alpha Concept", "C453B": "beta concept"}


@pytest.fixture(autouse=True)
def _offline_concepts(monkeypatch):
    """Group routes look concepts up in the CDISC Library; no network."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(
        concepts,
        "fetch_biomedical_concepts",
        lambda: [{"code": c, "title": t} for c, t in TITLES.items()],
    )
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])


_created_groups: list = []
_created_soas: list = []


@pytest.fixture(autouse=True)
def _cleanup():
    """Drop the groups and studies a test made."""
    yield
    from soa_builder.web.routers.soa_ui.editor import _soa_scoped_tables

    conn = _connect()
    try:
        cur = conn.cursor()
        for uid in _created_groups:
            cur.execute(
                "DELETE FROM concept_group_concept WHERE concept_group_uid=?",
                (uid,),
            )
            cur.execute(
                "DELETE FROM concept_group_audit WHERE concept_group_uid=?",
                (uid,),
            )
            cur.execute("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
        tables = _soa_scoped_tables(cur)
        for soa_id in _created_soas:
            for table in tables:
                cur.execute(f"DELETE FROM {table} WHERE soa_id=?", (soa_id,))
            cur.execute("DELETE FROM soa WHERE id=?", (soa_id,))
        conn.commit()
    finally:
        conn.close()
    _created_groups.clear()
    _created_soas.clear()


def _unique(label: str) -> str:
    return f"{label} {uuid.uuid4().hex[:8]}"


def _new_group(name: str, label=None, description=None) -> dict:
    r = client.post(
        "/concept-groups",
        json={"name": name, "label": label, "description": description},
    )
    assert r.status_code == 200, r.text
    group = r.json()
    _created_groups.append(group["concept_group_uid"])
    return group


def _add_concepts(group_id: int, codes: list) -> None:
    r = client.post(
        f"/concept-groups/{group_id}/concepts", json={"concept_codes": codes}
    )
    assert r.status_code == 200, r.text


def _new_soa(name: str) -> int:
    r = client.post(
        "/soa", json={"name": name, "study_id": f"TEST-{uuid.uuid4().hex[:12]}"}
    )
    assert r.status_code == 200, r.text
    _created_soas.append(r.json()["id"])
    return r.json()["id"]


def _new_surrogate(name: str, label: str) -> dict:
    r = client.post("/bc-surrogates", json={"name": name, "label": label})
    assert r.status_code == 200, r.text
    return r.json()


def _assign(soa_id: int, surrogate_id: int) -> None:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": "Assessment"})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    r = client.post(
        f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}"
    )
    assert r.status_code == 200, r.text


def _export_rows() -> list:
    r = client.get(EXPORT_URL)
    assert r.status_code == 200, r.text
    return list(csv.reader(io.StringIO(r.text)))


def _rows_for(group_uid: str) -> list:
    rows = _export_rows()
    return [dict(zip(HEADER, row)) for row in rows[1:] if row[0] == group_uid]


def test_export_is_a_csv_download_with_header():
    r = client.get(EXPORT_URL)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/csv")
    assert (
        r.headers["content-disposition"]
        == 'attachment; filename="custom_concept_groups.csv"'
    )
    assert next(csv.reader(io.StringIO(r.text))) == HEADER


def test_one_row_per_concept_and_surrogate_member():
    group = _new_group(_unique("Vitals"), label="VS", description="Vital signs")
    _add_concepts(group["id"], ["C453B", "C453A"])
    surrogate = _new_surrogate("PULSE_OX", "Pulse oximetry")
    studies = [_unique("Zeta study"), _unique("Alpha study")]
    for name in studies:
        _assign(_new_soa(name), surrogate["id"])
    r = client.post(
        f"/ui/concept-groups/{group['id']}/surrogates/add",
        data={"surrogate_id": surrogate["id"]},
        follow_redirects=False,
    )
    assert r.status_code == 303, r.text

    rows = _rows_for(group["concept_group_uid"])

    assert [
        (row["member_type"], row["member_code"], row["member_name"]) for row in rows
    ] == [
        ("BC", "C453A", "Alpha Concept"),
        ("BC", "C453B", "beta concept"),
        ("Surrogate", surrogate["surrogate_uid"], "PULSE_OX"),
    ]
    for row in rows:
        assert row["group_name"] == group["name"]
        assert row["group_label"] == "VS"
        assert row["group_description"] == "Vital signs"
    assert rows[0]["member_label"] == "" and rows[0]["used_in_soas"] == ""
    assert rows[2]["member_label"] == "Pulse oximetry"
    assert rows[2]["used_in_soas"] == "; ".join(sorted(studies, key=str.casefold))


def test_group_without_members_gets_one_blank_member_row():
    group = _new_group(_unique("Empty"))

    rows = _rows_for(group["concept_group_uid"])

    assert len(rows) == 1
    for column in ("member_type", "member_code", "member_name", "member_label"):
        assert rows[0][column] == ""
    assert rows[0]["used_in_soas"] == ""


def test_cdisc_groups_are_not_exported():
    uid = f"CDISC_TEST_{uuid.uuid4().hex[:8]}"
    _created_groups.append(uid)
    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO concept_group (concept_group_uid, name, source)"
            " VALUES (?, ?, 'cdisc')",
            (uid, _unique("CDISC group")),
        )
        conn.commit()
    finally:
        conn.close()

    assert _rows_for(uid) == []


def test_special_characters_round_trip():
    description = 'Has, commas "quotes"\nand a newline'
    group = _new_group(_unique("Tricky, name"), description=description)

    (row,) = _rows_for(group["concept_group_uid"])

    assert row["group_name"] == group["name"]
    assert row["group_description"] == description


def test_concept_groups_page_links_to_export():
    r = client.get("/ui/concept-groups")
    assert r.status_code == 200
    assert f'href="{EXPORT_URL}"' in r.text
