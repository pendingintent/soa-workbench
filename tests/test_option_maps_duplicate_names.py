"""Edit-page dropdowns must offer every entity, even when names repeat.

The {label: uid} option maps used to be keyed by name alone, so two
encounters (epochs, timelines, instances, conditions) with the same
name collapsed into one option. A row pointing at the lost uid then
rendered with nothing selected and, since a select sent empty now
clears the field, saving any other field on that row erased the
link.
"""

import re

from fastapi.testclient import TestClient

from soa_builder.web import utils
from soa_builder.web.app import app
from soa_builder.web.db import _connect

client = TestClient(app)


def _new_soa(name: str) -> int:
    return client.post("/soa", json={"name": name}).json()["id"]


def _visit(soa_id: int, name: str) -> str:
    resp = client.post(f"/soa/{soa_id}/visits", json={"name": name})
    assert resp.status_code == 201, resp.text
    conn = _connect()
    try:
        (uid,) = conn.execute(
            "SELECT encounter_uid FROM visit WHERE id=?", (resp.json()["id"],)
        ).fetchone()
    finally:
        conn.close()
    return uid


def test_encounter_options_keep_every_uid_when_names_repeat():
    soa_id = _new_soa("Duplicate encounter names")
    first = _visit(soa_id, "Treatment Visit")
    second = _visit(soa_id, "Treatment Visit")

    options = utils.get_encounter_id(soa_id)

    assert sorted(options.values()) == sorted([first, second])
    assert len(options) == 2


def test_saving_instance_keeps_encounter_with_repeated_name():
    soa_id = _new_soa("Duplicate encounter instance save")
    first = _visit(soa_id, "Treatment Visit")
    _visit(soa_id, "Treatment Visit")
    resp = client.post(
        f"/soa/{soa_id}/instances",
        json={"name": "I1", "encounter_uid": first},
    )
    assert resp.status_code == 201, resp.text
    instance_id = resp.json()["id"]

    page = client.get(f"/ui/soa/{soa_id}/instances").text
    selected = re.findall(r'<option value="([^"]+)" selected', page)
    assert first in selected

    # What the browser posts for that row: the selected encounter.
    resp = client.post(
        f"/ui/soa/{soa_id}/instances/{instance_id}/update",
        data={"name": "I1 renamed", "encounter_uid": first},
        follow_redirects=False,
    )
    assert resp.status_code in (200, 303), resp.text
    rows = client.get(f"/soa/{soa_id}/instances").json()
    row = next(r for r in rows if r["id"] == instance_id)
    assert row["encounter_uid"] == first


def test_unique_names_keep_plain_labels():
    soa_id = _new_soa("Unique encounter names")
    screening = _visit(soa_id, "Screening")
    day1 = _visit(soa_id, "Day 1")

    assert utils.get_encounter_id(soa_id) == {"Screening": screening, "Day 1": day1}
