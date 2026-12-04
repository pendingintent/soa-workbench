"""BC Surrogates CSV export (issue #466).

The curation team receives one row per surrogate on the workbench,
with its concept group and every place it is used ("{soa_id}:
{Activity Name}", as the /ui/bc-surrogates page lists them, #470).
"""

import csv
import io
import uuid

import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect

client = TestClient(app)

EXPORT_URL = "/ui/bc-surrogates/export/csv"
HEADER = [
    "surrogate_uid",
    "name",
    "label",
    "description",
    "reference",
    "concept_group_uid",
    "concept_group_name",
    "used_in",
]


@pytest.fixture(autouse=True)
def _offline_concepts(monkeypatch):
    """UI routes read the CDISC Library; no network."""
    from soa_builder.web.services import concepts

    monkeypatch.setattr(concepts, "fetch_biomedical_concepts", lambda: [])
    monkeypatch.setattr(concepts, "fetch_biomedical_concept_categories", lambda: [])


_created_soas: list = []
_created_surrogates: list = []
_created_groups: list = []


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
        for uid in _created_groups:
            cur.execute("DELETE FROM concept_group WHERE concept_group_uid=?", (uid,))
        conn.commit()
    finally:
        conn.close()
    _created_soas.clear()
    _created_surrogates.clear()
    _created_groups.clear()


def _unique(label: str) -> str:
    return f"{label} {uuid.uuid4().hex[:8]}"


def _new_soa() -> int:
    r = client.post("/soa", json={"name": _unique("Study")})
    assert r.status_code == 200, r.text
    _created_soas.append(r.json()["id"])
    return r.json()["id"]


def _new_surrogate(name: str, **fields) -> dict:
    r = client.post("/bc-surrogates", json={"name": name, **fields})
    assert r.status_code == 200, r.text
    _created_surrogates.append(r.json()["id"])
    return r.json()


def _assign(soa_id: int, activity_name: str, surrogate_id: int) -> None:
    r = client.post(f"/soa/{soa_id}/activities", json={"name": activity_name})
    assert r.status_code == 200, r.text
    activity_id = r.json()["activity_id"]
    r = client.post(
        f"/soa/{soa_id}/activities/{activity_id}/bc-surrogates/{surrogate_id}"
    )
    assert r.status_code == 200, r.text


def _row_for(uid: str) -> dict:
    r = client.get(EXPORT_URL)
    assert r.status_code == 200, r.text
    rows = [dict(zip(HEADER, row)) for row in list(csv.reader(io.StringIO(r.text)))[1:]]
    (row,) = [row for row in rows if row["surrogate_uid"] == uid]
    return row


def test_export_is_a_csv_download_with_header():
    r = client.get(EXPORT_URL)
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/csv")
    assert (
        r.headers["content-disposition"] == 'attachment; filename="bc_surrogates.csv"'
    )
    assert next(csv.reader(io.StringIO(r.text))) == HEADER


def test_grouped_surrogate_used_in_two_studies():
    group = client.post("/concept-groups", json={"name": _unique("Vitals")}).json()
    _created_groups.append(group["concept_group_uid"])
    surrogate = _new_surrogate(
        "PULSE_OX", label="Pulse oximetry", reference="https://example.org"
    )
    client.post(
        f"/ui/concept-groups/{group['id']}/surrogates/add",
        data={"surrogate_id": surrogate["id"]},
        follow_redirects=False,
    )
    first, second = sorted([_new_soa(), _new_soa()])
    _assign(first, "Weight", surrogate["id"])
    _assign(first, "Vital Signs", surrogate["id"])
    _assign(second, "Vital Signs", surrogate["id"])

    row = _row_for(surrogate["surrogate_uid"])

    assert row == {
        "surrogate_uid": surrogate["surrogate_uid"],
        "name": "PULSE_OX",
        "label": "Pulse oximetry",
        "description": "",
        "reference": "https://example.org",
        "concept_group_uid": group["concept_group_uid"],
        "concept_group_name": group["name"],
        "used_in": (f"{first}: Vital Signs; {first}: Weight; {second}: Vital Signs"),
    }


def test_unused_surrogate_without_group_still_gets_a_row():
    surrogate = _new_surrogate(_unique("Idle"))

    row = _row_for(surrogate["surrogate_uid"])

    assert row["concept_group_uid"] == ""
    assert row["concept_group_name"] == ""
    assert row["used_in"] == ""


def test_missing_activity_shows_its_uid():
    surrogate = _new_surrogate(_unique("Orphan"))
    soa_id = _new_soa()
    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO activity_surrogate (soa_id, activity_uid, surrogate_uid)"
            " VALUES (?, 'Activity_9999', ?)",
            (soa_id, surrogate["surrogate_uid"]),
        )
        conn.commit()
    finally:
        conn.close()

    assert _row_for(surrogate["surrogate_uid"])["used_in"] == f"{soa_id}: Activity_9999"


def test_special_characters_round_trip():
    description = 'Has, commas "quotes"\nand a newline'
    surrogate = _new_surrogate(_unique("Tricky, name"), description=description)

    row = _row_for(surrogate["surrogate_uid"])

    assert row["name"] == surrogate["name"]
    assert row["description"] == description


def test_surrogates_page_links_to_export():
    r = client.get("/ui/bc-surrogates")
    assert r.status_code == 200
    assert f'href="{EXPORT_URL}"' in r.text
