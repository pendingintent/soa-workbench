"""Exported spreadsheets never run user text as a formula (issue #476).

CSV and XLSX downloads carry free text (names, labels, descriptions,
activity names). A spreadsheet app runs a CSV cell that starts with
= + - @ (or a tab or carriage return) as a formula, and openpyxl
stores an XLSX string that starts with = as one. Report exports
escape or defuse such values. SDTM trial design CSVs are dataset
content for submission tooling and stay unchanged.
"""

import csv
import io
import uuid
from unittest.mock import patch

import openpyxl
import pytest
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.utils import csv_safe, csv_safe_row, defuse_xlsx_formulas

client = TestClient(app)


# --- Helpers -----------------------------------------------------------


@pytest.mark.parametrize("value", ["=1+1", "+cmd", "-2+3", "@SUM(1)", "\t=1", "\r=1"])
def test_csv_safe_escapes_formula_prefixes(value):
    assert csv_safe(value) == "'" + value


@pytest.mark.parametrize("value", ["plain", "", "a=b", "x+1", None, 5, 2.5, -3])
def test_csv_safe_leaves_other_values_alone(value):
    assert csv_safe(value) == value


def test_csv_safe_row_handles_dicts_and_sequences():
    assert csv_safe_row({"a": "=x", "b": "ok", "c": 1}) == {
        "a": "'=x",
        "b": "ok",
        "c": 1,
    }
    assert csv_safe_row(["=x", "ok", 1]) == ["'=x", "ok", 1]


def test_defuse_xlsx_formulas_keeps_the_text():
    wb = openpyxl.Workbook()
    ws = wb.active
    ws["A1"] = "=1+1"
    ws["A2"] = "plain"
    assert ws["A1"].data_type == "f"

    defuse_xlsx_formulas(wb)

    assert ws["A1"].data_type == "s"
    assert ws["A1"].value == "=1+1"
    assert ws["A2"].value == "plain"


# --- CSV exports -------------------------------------------------------


def _csv_rows(resp) -> list:
    assert resp.status_code == 200, resp.text
    return list(csv.DictReader(io.StringIO(resp.text)))


def test_surrogates_csv_escapes_formulas():
    name = f'=HYPERLINK("http://x","{uuid.uuid4().hex[:6]}")'
    resp = client.post("/bc-surrogates", json={"name": name})
    assert resp.status_code == 200, resp.text

    rows = _csv_rows(client.get("/ui/bc-surrogates/export/csv"))

    assert "'" + name in {r["name"] for r in rows}
    assert name not in {r["name"] for r in rows}


def test_concept_groups_csv_escapes_formulas():
    name = f"Group {uuid.uuid4().hex[:6]}"
    resp = client.post("/concept-groups", json={"name": name, "description": "+cmd"})
    assert resp.status_code in (200, 201), resp.text

    rows = _csv_rows(client.get("/ui/concept-groups/export/csv"))

    (row,) = [r for r in rows if r["group_name"] == name]
    assert row["group_description"] == "'+cmd"


def test_unassigned_concepts_csv_escapes_formulas():
    concepts = [{"code": "C1", "title": "@SUM(1)"}, {"code": "C2", "title": "Ok"}]
    with patch(
        "soa_builder.web.routers.concepts_admin._compute_unassigned_concepts",
        return_value=concepts,
    ):
        rows = _csv_rows(client.get("/ui/bc/unassigned-concepts/export/csv"))

    assert [(r["code"], r["title"]) for r in rows] == [
        ("C1", "'@SUM(1)"),
        ("C2", "Ok"),
    ]


def test_tdd_csv_is_left_unchanged():
    """Dataset content: an ISO 8601 duration like -P2D is a real value."""
    soa_id = client.post("/soa", json={"name": f"TDD {uuid.uuid4().hex[:6]}"}).json()[
        "id"
    ]
    row = {"STUDYID": "S1", "DOMAIN": "TV", "TVSTRL": "-P2D", "TVENRL": "=end"}
    with patch("soa_builder.web.routers.tdd._build", return_value=[row]):
        rows = _csv_rows(client.get(f"/soa/{soa_id}/tdd/tv/csv"))

    assert rows[0]["TVSTRL"] == "-P2D"
    assert rows[0]["TVENRL"] == "=end"


# --- XLSX exports ------------------------------------------------------


def _formula_cells(content: bytes) -> list:
    wb = openpyxl.load_workbook(io.BytesIO(content))
    return [
        (ws.title, cell.coordinate, cell.value)
        for ws in wb.worksheets
        for row in ws.iter_rows()
        for cell in row
        if cell.data_type == "f"
    ]


def _cell_values(content: bytes) -> set:
    wb = openpyxl.load_workbook(io.BytesIO(content))
    return {
        cell.value
        for ws in wb.worksheets
        for row in ws.iter_rows()
        for cell in row
        if cell.value is not None
    }


def test_soa_workbook_has_no_formulas():
    soa_id = client.post("/soa", json={"name": f"XLSX {uuid.uuid4().hex[:6]}"}).json()[
        "id"
    ]
    resp = client.post(f"/soa/{soa_id}/instances", json={"name": "Visit 1"})
    assert resp.status_code in (200, 201), resp.text
    resp = client.post(f"/soa/{soa_id}/activities", json={"name": "=1+1"})
    assert resp.status_code in (200, 201), resp.text

    resp = client.get(f"/soa/{soa_id}/export/xlsx")

    assert resp.status_code == 200, resp.text
    assert _formula_cells(resp.content) == []
    assert "=1+1" in _cell_values(resp.content)


def test_rollback_audit_workbook_has_no_formulas():
    soa_id = client.post("/soa", json={"name": f"RB {uuid.uuid4().hex[:6]}"}).json()[
        "id"
    ]
    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO rollback_audit (soa_id, freeze_id, performed_at)"
            " VALUES (?, 1, '=1+1')",
            (soa_id,),
        )
        conn.commit()
    finally:
        conn.close()

    resp = client.get(f"/soa/{soa_id}/rollback_audit/export/xlsx")

    assert resp.status_code == 200, resp.text
    assert _formula_cells(resp.content) == []
    assert "=1+1" in _cell_values(resp.content)
