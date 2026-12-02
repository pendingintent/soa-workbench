"""Guided study setup wizard (issue #382).

Study Details -> Titles -> Epochs -> Arms -> Encounters -> Activities
-> Biomedical Concepts -> Review. Each step reuses the existing create
helpers, so UIDs and audit rows match the rest of the workbench.
"""

import json
import uuid

import pytest

from fastapi import HTTPException
from fastapi.testclient import TestClient

from soa_builder.web.app import app
from soa_builder.web.db import _connect
from soa_builder.web.migrations.m0115_wizard_state import m0115_wizard_state
from soa_builder.web.services import concepts as concepts_service

client = TestClient(app)

CONCEPTS = [
    {"code": "C49676", "title": "Pulse Rate"},
    {"code": "C25298", "title": "Systolic Blood Pressure"},
]


def _query(sql, params=()):
    conn = _connect()
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _state(soa_id):
    rows = _query(
        "SELECT current_step, completed_steps, status FROM wizard_state WHERE soa_id=?",
        (soa_id,),
    )
    if not rows:
        return None
    step, completed, status = rows[0]
    return {"step": step, "completed": json.loads(completed), "status": status}


def _post(soa_id, step, **data):
    return client.post(f"/ui/wizard/{soa_id}/{step}", data=data, follow_redirects=False)


def _new_study(**overrides):
    data = {
        "name": "Wizard Study",
        "study_id": f"WIZ-{uuid.uuid4().hex[:8]}",
        "study_label": "WIZ",
        "study_description": "Built by the wizard",
    }
    data.update(overrides)
    resp = client.post("/ui/wizard/new", data=data, follow_redirects=False)
    assert resp.status_code == 303, resp.text
    soa_id = int(resp.headers["location"].split("/")[3])
    return soa_id, resp


@pytest.fixture
def soa_id():
    return _new_study()[0]


@pytest.fixture
def no_concepts(monkeypatch):
    monkeypatch.setattr(concepts_service, "fetch_biomedical_concepts", lambda: [])


@pytest.fixture
def fake_concepts(monkeypatch):
    monkeypatch.setattr(concepts_service, "fetch_biomedical_concepts", lambda: CONCEPTS)


# --- Step 1: study details -------------------------------------------


def test_new_wizard_page_renders_study_step():
    resp = client.get("/ui/wizard/new")
    assert resp.status_code == 200
    assert 'data-help-key="study"' in resp.text
    assert 'action="/ui/wizard/new"' in resp.text


def test_creating_study_starts_a_draft_and_moves_to_titles():
    soa_id, resp = _new_study()
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/titles"
    assert _state(soa_id) == {
        "step": "titles",
        "completed": ["study"],
        "status": "draft",
    }
    row = _query("SELECT name, study_label FROM soa WHERE id=?", (soa_id,))
    assert row == [("Wizard Study", "WIZ")]


def test_duplicate_study_id_rerenders_with_error():
    _, _ = _new_study(study_id="WIZ-DUPLICATE-1")
    resp = client.post(
        "/ui/wizard/new",
        data={"name": "Again", "study_id": "WIZ-DUPLICATE-1"},
        follow_redirects=False,
    )
    assert resp.status_code == 400
    assert "study_id already exists" in resp.text


def test_study_id_is_required():
    resp = client.post(
        "/ui/wizard/new",
        data={"name": "No id", "study_id": " "},
        follow_redirects=False,
    )
    assert resp.status_code == 400
    assert "required" in resp.text


def test_study_step_updates_existing_study(soa_id):
    resp = _post(
        soa_id,
        "study",
        action="continue",
        name="Renamed",
        study_id="",
        study_label="NEW",
        study_description="",
    )
    assert resp.status_code == 303
    assert _query("SELECT name, study_label FROM soa WHERE id=?", (soa_id,)) == [
        ("Renamed", "NEW")
    ]


# --- Entity steps reuse the existing helpers --------------------------


def test_titles_step_creates_title(soa_id):
    resp = _post(soa_id, "titles", action="add", text="A Phase 2 Study")
    assert resp.status_code == 303
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/titles"
    rows = _query(
        "SELECT study_title_uid, text FROM study_title WHERE soa_id=?", (soa_id,)
    )
    assert rows == [("StudyTitle_1", "A Phase 2 Study")]
    page = client.get(f"/ui/wizard/{soa_id}/titles")
    assert "A Phase 2 Study" in page.text


def test_epochs_step_creates_epoch_with_uid_and_audit(soa_id):
    _post(soa_id, "epochs", action="add", name="Screening")
    rows = _query("SELECT id, epoch_uid FROM epoch WHERE soa_id=?", (soa_id,))
    assert [r[1] for r in rows] == ["StudyEpoch_1"]
    audit = _query(
        "SELECT action FROM epoch_audit WHERE soa_id=? AND epoch_id=?",
        (soa_id, rows[0][0]),
    )
    assert ("create",) in audit


def test_add_without_name_rerenders_with_error(soa_id):
    resp = _post(soa_id, "epochs", action="add", name=" ")
    assert resp.status_code == 400
    assert "Epoch name required" in resp.text


def test_arms_step_creates_arm(soa_id):
    _post(soa_id, "arms", action="add", name="Drug A")
    rows = _query("SELECT arm_uid FROM arm WHERE soa_id=?", (soa_id,))
    assert rows == [("StudyArm_1",)]


def test_encounters_step_creates_timeline_and_instances(soa_id):
    # Epochs exist, but an encounter is created without choosing one:
    # in USDM an Encounter has no epoch, and the instance's epochId is
    # optional (set later on the edit page if wanted).
    _post(soa_id, "epochs", action="add", name="Screening")
    _post(soa_id, "epochs", action="add", name="Treatment")
    resp = _post(soa_id, "encounters", action="add", name="Visit 1")
    assert resp.status_code == 303
    _post(soa_id, "encounters", action="add", name="Visit 2")

    timelines = _query(
        "SELECT schedule_timeline_uid, main_timeline FROM schedule_timelines"
        " WHERE soa_id=?",
        (soa_id,),
    )
    assert len(timelines) == 1
    timeline_uid, main = timelines[0]
    assert main == 1

    visits = _query(
        "SELECT encounter_uid FROM visit WHERE soa_id=? ORDER BY id", (soa_id,)
    )
    assert [v[0] for v in visits] == ["Encounter_1", "Encounter_2"]

    instances = _query(
        "SELECT encounter_uid, epoch_uid, member_of_timeline FROM instances"
        " WHERE soa_id=? ORDER BY order_index",
        (soa_id,),
    )
    assert instances == [
        ("Encounter_1", None, timeline_uid),
        ("Encounter_2", None, timeline_uid),
    ]


def test_encounters_step_has_no_epoch_select(soa_id):
    _post(soa_id, "epochs", action="add", name="Screening")
    page = client.get(f"/ui/wizard/{soa_id}/encounters")
    assert page.status_code == 200
    assert 'name="epoch_uid"' not in page.text
    assert 'id="wz-epoch"' not in page.text


def test_encounters_step_ignores_a_posted_epoch(soa_id):
    _post(soa_id, "epochs", action="add", name="Screening")
    _post(soa_id, "encounters", action="add", name="V1", epoch_uid="StudyEpoch_1")
    rows = _query("SELECT epoch_uid FROM instances WHERE soa_id=?", (soa_id,))
    assert rows == [(None,)]


def _build_schedule(soa_id):
    _post(soa_id, "epochs", action="add", name="Treatment")
    _post(soa_id, "encounters", action="add", name="Day 1")
    _post(soa_id, "encounters", action="add", name="Day 8")
    _post(soa_id, "activities", action="add", name="Vital Signs")
    _post(soa_id, "activities", action="add", name="ECG")
    instances = [
        r[0]
        for r in _query(
            "SELECT id FROM instances WHERE soa_id=? ORDER BY order_index",
            (soa_id,),
        )
    ]
    activities = [
        r[0]
        for r in _query(
            "SELECT id FROM activity WHERE soa_id=? ORDER BY order_index",
            (soa_id,),
        )
    ]
    return instances, activities


def _cells(soa_id):
    return set(
        _query(
            "SELECT instance_id, activity_id FROM matrix_cells WHERE soa_id=?",
            (soa_id,),
        )
    )


def test_activities_grid_writes_matrix_cells(soa_id):
    (day1, day8), (vitals, ecg) = _build_schedule(soa_id)
    resp = client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={
            "action": "save",
            "grid": "1",
            "cell": [f"{day1}:{vitals}", f"{day8}:{vitals}", f"{day1}:{ecg}"],
        },
        follow_redirects=False,
    )
    assert resp.status_code == 303
    assert _cells(soa_id) == {(day1, vitals), (day8, vitals), (day1, ecg)}

    # Unticking removes the cell; the grid is the full desired state.
    client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={"action": "save", "grid": "1", "cell": [f"{day1}:{ecg}"]},
        follow_redirects=False,
    )
    assert _cells(soa_id) == {(day1, ecg)}


def test_activities_grid_ignores_ids_from_other_studies(soa_id):
    (day1, _), (vitals, _) = _build_schedule(soa_id)
    client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={"action": "save", "grid": "1", "cell": ["999999:999999", "x:y"]},
        follow_redirects=False,
    )
    assert _cells(soa_id) == set()


def test_activities_page_shows_grid(soa_id):
    (day1, _), (vitals, _) = _build_schedule(soa_id)
    page = client.get(f"/ui/wizard/{soa_id}/activities")
    assert f'value="{day1}:{vitals}"' in page.text
    assert "Day 8" in page.text


def _encounter_with_epoch_on_instance(soa_id):
    """An encounter with a label whose instance also has an epoch.

    Instances made by the wizard before the epoch prompt was removed,
    or edited on the edit page, can carry an epoch; the wizard's
    column headings must still show the encounter label, not that
    epoch.
    """
    _post(soa_id, "epochs", action="add", name="EpochShouldNotShow")
    _post(soa_id, "encounters", action="add", name="Day 1", label="D1-LABEL")
    _post(soa_id, "activities", action="add", name="Vital Signs")
    conn = _connect()
    try:
        conn.execute(
            "UPDATE instances SET epoch_uid='StudyEpoch_1' WHERE soa_id=?",
            (soa_id,),
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("step", ["activities", "review"])
def test_matrix_columns_show_encounter_label_not_epoch(soa_id, step):
    _encounter_with_epoch_on_instance(soa_id)
    page = client.get(f"/ui/wizard/{soa_id}/{step}")
    assert page.status_code == 200
    assert "D1-LABEL" in page.text
    assert "EpochShouldNotShow" not in page.text


def _concept_rows(soa_id):
    return _query(
        "SELECT activity_id, concept_code FROM activity_concept"
        " WHERE soa_id=? ORDER BY activity_id, concept_code",
        (soa_id,),
    )


def _concept_action(soa_id, action, activity_id, code, htmx=False):
    headers = {"HX-Request": "true"} if htmx else {}
    return client.post(
        f"/ui/wizard/{soa_id}/concepts",
        data={"action": action, "activity_id": activity_id, "concept_code": code},
        headers=headers,
        follow_redirects=False,
    )


def test_concepts_page_offers_one_by_one_add(soa_id, fake_concepts):
    _, (vitals, _) = _build_schedule(soa_id)
    page = client.get(f"/ui/wizard/{soa_id}/concepts")
    assert page.status_code == 200
    assert f'id="wz-concept-row-{vitals}"' in page.text
    assert 'name="concept_code"' in page.text
    assert 'value="add_concept"' in page.text
    assert "Pulse Rate" in page.text
    # A filter box to find concepts, and no bulk multi-select
    assert "am-wizard-filter" in page.text
    assert "multiple" not in page.text.split('id="wz-concepts-table"')[1]


def test_concepts_added_one_by_one(soa_id, fake_concepts):
    _, (vitals, ecg) = _build_schedule(soa_id)
    assert _concept_action(soa_id, "add_concept", vitals, "C49676").status_code == 303
    _concept_action(soa_id, "add_concept", vitals, "C25298")
    _concept_action(soa_id, "add_concept", ecg, "C49676")
    assert _concept_rows(soa_id) == [
        (vitals, "C25298"),
        (vitals, "C49676"),
        (ecg, "C49676"),
    ]
    # Adding the same concept again is a no-op
    _concept_action(soa_id, "add_concept", vitals, "C49676")
    assert len(_concept_rows(soa_id)) == 3


def test_concept_removed(soa_id, fake_concepts):
    _, (vitals, _) = _build_schedule(soa_id)
    _concept_action(soa_id, "add_concept", vitals, "C49676")
    _concept_action(soa_id, "add_concept", vitals, "C25298")
    _concept_action(soa_id, "remove_concept", vitals, "C49676")
    assert _concept_rows(soa_id) == [(vitals, "C25298")]


def test_htmx_add_returns_only_the_activity_row(soa_id, fake_concepts):
    _, (vitals, _) = _build_schedule(soa_id)
    resp = _concept_action(soa_id, "add_concept", vitals, "C49676", htmx=True)
    assert resp.status_code == 200
    assert resp.text.lstrip().startswith(f'<tr id="wz-concept-row-{vitals}"')
    assert "<html" not in resp.text
    # The assigned concept shows as a removable chip ...
    assert "Pulse Rate" in resp.text
    assert 'value="remove_concept"' in resp.text
    # ... and is no longer offered in the add list
    assert '<option value="C49676"' not in resp.text
    assert '<option value="C25298"' in resp.text


def test_unknown_concept_is_rejected(soa_id, fake_concepts):
    _, (vitals, _) = _build_schedule(soa_id)
    resp = _concept_action(soa_id, "add_concept", vitals, "C00000", htmx=True)
    assert resp.status_code == 200
    assert "Choose a concept from the list" in resp.text
    assert _concept_rows(soa_id) == []


HX_SYNC = 'hx-sync="closest tr:queue all"'


def test_concept_row_requests_are_serialised(soa_id, fake_concepts):
    """Every add/remove form in a row queues behind the row's in-flight
    request, so a quick remove-then-add can't send two full concept
    lists at once and have the second undo the first."""
    _, (vitals, _) = _build_schedule(soa_id)
    _concept_action(soa_id, "add_concept", vitals, "C49676")
    _concept_action(soa_id, "add_concept", vitals, "C25298")

    page = client.get(f"/ui/wizard/{soa_id}/concepts").text
    row = page.split(f'<tr id="wz-concept-row-{vitals}"')[1].split("</tr>")[0]
    # 2 remove chips + 1 add form, every one serialised on the row
    assert row.count("hx-post=") == 3
    assert row.count(HX_SYNC) == 3

    # The row HTMX swaps back in keeps the attribute on every form
    swapped = _concept_action(soa_id, "remove_concept", vitals, "C25298", htmx=True)
    assert swapped.text.count("hx-post=") == 2
    assert swapped.text.count(HX_SYNC) == 2


def test_activity_from_another_study_is_rejected(soa_id, fake_concepts):
    other, _ = _new_study()
    _, (vitals, _) = _build_schedule(other)
    resp = _concept_action(soa_id, "add_concept", vitals, "C49676")
    assert resp.status_code == 404
    assert _concept_rows(other) == []


def test_concepts_step_offline_shows_notice(soa_id, no_concepts):
    _post(soa_id, "activities", action="add", name="Vital Signs")
    page = client.get(f"/ui/wizard/{soa_id}/concepts")
    assert page.status_code == 200
    assert "No biomedical concepts are available" in page.text


# --- Navigation and state ---------------------------------------------


def test_continue_requires_an_entity_on_required_steps(soa_id):
    resp = _post(soa_id, "epochs", action="continue")
    assert resp.status_code == 400
    assert "Add at least one" in resp.text
    assert _state(soa_id)["completed"] == ["study"]


def test_continue_marks_step_complete_and_advances(soa_id):
    _post(soa_id, "epochs", action="add", name="Screening")
    resp = _post(soa_id, "epochs", action="continue")
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/arms"
    state = _state(soa_id)
    assert state["step"] == "arms"
    assert "epochs" in state["completed"]


def test_titles_step_is_optional(soa_id):
    resp = _post(soa_id, "titles", action="continue")
    assert resp.status_code == 303
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/epochs"


def test_back_and_skip(soa_id):
    resp = _post(soa_id, "arms", action="back")
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/epochs"
    resp = _post(soa_id, "arms", action="skip")
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/encounters"
    state = _state(soa_id)
    assert state["step"] == "encounters"
    assert "arms" not in state["completed"]


def test_resume_redirects_to_current_step(soa_id):
    _post(soa_id, "titles", action="skip")
    resp = client.get(f"/ui/wizard/{soa_id}", follow_redirects=False)
    assert resp.status_code == 303
    assert resp.headers["location"] == f"/ui/wizard/{soa_id}/epochs"


def test_resume_without_state_starts_at_study_step():
    plain = client.post("/soa", json={"name": "Pre-wizard"}).json()["id"]
    resp = client.get(f"/ui/wizard/{plain}", follow_redirects=False)
    assert resp.headers["location"] == f"/ui/wizard/{plain}/study"


def test_unknown_step_is_404(soa_id):
    assert client.get(f"/ui/wizard/{soa_id}/nope").status_code == 404
    assert _post(soa_id, "nope", action="continue").status_code == 404


def test_missing_study_is_404():
    assert client.get("/ui/wizard/999999/epochs").status_code == 404


def test_every_step_renders_with_help(soa_id, no_concepts):
    for step, key in [
        ("study", "study"),
        ("titles", "title"),
        ("epochs", "epoch"),
        ("arms", "arm"),
        ("encounters", "encounter"),
        ("activities", "activity"),
        ("concepts", "biomedical_concept"),
        ("review", "matrix"),
    ]:
        resp = client.get(f"/ui/wizard/{soa_id}/{step}")
        assert resp.status_code == 200, step
        assert f'data-help-key="{key}"' in resp.text, step
        assert 'class="am-wizard-progress"' in resp.text, step


# --- Finish -----------------------------------------------------------


def test_finish_refuses_until_required_steps_have_data(soa_id):
    resp = client.post(f"/ui/wizard/{soa_id}/finish", follow_redirects=False)
    assert resp.status_code == 400
    assert "Epochs" in resp.text
    assert _state(soa_id)["status"] == "draft"


def test_full_walkthrough_builds_a_matrix(soa_id, no_concepts):
    _post(soa_id, "titles", action="add", text="Official Title")
    _post(soa_id, "arms", action="add", name="Placebo")
    (day1, day8), (vitals, ecg) = _build_schedule(soa_id)
    client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={"action": "save", "grid": "1", "cell": [f"{day1}:{vitals}"]},
        follow_redirects=False,
    )

    review = client.get(f"/ui/wizard/{soa_id}/review")
    assert 'class="fz-table am-wizard-matrix"' in review.text
    assert "Vital Signs" in review.text

    resp = client.post(f"/ui/wizard/{soa_id}/finish", follow_redirects=False)
    assert resp.status_code == 303
    assert resp.headers["location"] == f"/ui/soa/{soa_id}/edit"
    assert _state(soa_id)["status"] == "complete"

    edit = client.get(f"/ui/soa/{soa_id}/edit")
    assert "Day 1" in edit.text
    assert 'data-step="matrix" data-done="1"' in edit.text


# --- Entry points and persistence -------------------------------------


def test_index_links_to_wizard():
    assert 'href="/ui/wizard/new"' in client.get("/").text


def _wizard_button(page_html, soa_id):
    """Return the edit page's guided-setup button text, asserting it is
    outside the collapsible checklist so it shows even when collapsed."""
    href = f'href="/ui/wizard/{soa_id}"'
    assert href in page_html
    checklist = page_html.split('<details id="setup-checklist"')[1].split("</details>")[
        0
    ]
    assert href not in checklist
    return page_html.split(href)[1].split("</a>")[0]


def test_edit_page_offers_continue_for_drafts(soa_id):
    edit = client.get(f"/ui/soa/{soa_id}/edit")
    assert "Continue guided setup" in _wizard_button(edit.text, soa_id)


def test_edit_page_offers_wizard_for_studies_built_elsewhere():
    plain = client.post("/soa", json={"name": "Built by hand"}).json()["id"]
    edit = client.get(f"/ui/soa/{plain}/edit")
    assert "Use guided setup" in _wizard_button(edit.text, plain)


def test_edit_page_keeps_wizard_link_when_everything_is_done(soa_id, fake_concepts):
    """A finished study, with every checklist step done, must still be
    able to go back into the wizard from the edit page."""
    _post(soa_id, "titles", action="add", text="Official Title")
    _post(soa_id, "arms", action="add", name="Placebo")
    (day1, _), (vitals, _) = _build_schedule(soa_id)
    client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={"action": "save", "grid": "1", "cell": [f"{day1}:{vitals}"]},
        follow_redirects=False,
    )
    _concept_action(soa_id, "add_concept", vitals, "C49676")
    finish = client.post(f"/ui/wizard/{soa_id}/finish", follow_redirects=False)
    assert finish.status_code == 303
    assert _state(soa_id)["status"] == "complete"

    edit = client.get(f"/ui/soa/{soa_id}/edit")
    assert "9 of 9 complete" in edit.text
    assert "Open guided setup" in _wizard_button(edit.text, soa_id)
    # ... and it leads back into the wizard
    resume = client.get(f"/ui/wizard/{soa_id}", follow_redirects=False)
    assert resume.status_code == 303
    assert resume.headers["location"].startswith(f"/ui/wizard/{soa_id}/")


def test_migration_is_idempotent():
    m0115_wizard_state()
    m0115_wizard_state()


def test_deleting_study_removes_wizard_state(soa_id):
    assert _state(soa_id) is not None
    study_id = _query("SELECT study_id FROM soa WHERE id=?", (soa_id,))[0][0]
    resp = client.post(f"/ui/soa/{soa_id}/delete", data={"confirm_study_id": study_id})
    assert resp.status_code == 200
    assert _state(soa_id) is None


def test_activities_grid_keeps_cells_the_page_did_not_show(soa_id):
    """The grid is the desired state only for the rows and columns it
    showed. A cell added since the page loaded (another tab, or the
    editor) must survive a save from the stale page."""
    (day1, day8), (vitals, ecg) = _build_schedule(soa_id)
    client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={"action": "save", "grid": "1", "cell": [f"{day8}:{vitals}"]},
        follow_redirects=False,
    )
    # The stale page showed only Day 1, with both activities.
    resp = client.post(
        f"/ui/wizard/{soa_id}/activities",
        data={
            "action": "save",
            "grid": "1",
            "grid_instance": [str(day1)],
            "grid_activity": [str(vitals), str(ecg)],
            "cell": [f"{day1}:{ecg}"],
        },
        follow_redirects=False,
    )

    assert resp.status_code == 303
    assert _cells(soa_id) == {(day1, ecg), (day8, vitals)}


def test_activities_page_posts_the_rows_and_columns_it_shows(soa_id):
    (day1, day8), (vitals, ecg) = _build_schedule(soa_id)
    page = client.get(f"/ui/wizard/{soa_id}/activities").text
    for inst in (day1, day8):
        assert f'name="grid_instance" value="{inst}"' in page
    for act in (vitals, ecg):
        assert f'name="grid_activity" value="{act}"' in page


def test_concurrent_main_timeline_create_is_refused(monkeypatch):
    """Two requests can both pass the up-front main-timeline check.
    The insert itself must refuse a second main timeline."""
    from soa_builder.web.routers import schedule_timelines as timelines_router

    soa_id = client.post("/soa", json={"name": "Two mains race"}).json()["id"]
    monkeypatch.setattr(timelines_router, "_assert_main_unique", lambda *a, **k: None)
    first = client.post(
        f"/soa/{soa_id}/schedule_timelines",
        json={"name": "Main", "main_timeline": True},
    )
    second = client.post(
        f"/soa/{soa_id}/schedule_timelines",
        json={"name": "Main", "main_timeline": True},
    )

    assert first.status_code in (200, 201)
    assert second.status_code == 400
    assert (
        len(
            _query(
                "SELECT 1 FROM schedule_timelines WHERE soa_id=? AND main_timeline=1",
                (soa_id,),
            )
        )
        == 1
    )


def test_wizard_uses_the_main_timeline_another_request_created(monkeypatch, soa_id):
    """If another request creates the main timeline between the wizard's
    check and its own create, the wizard uses that timeline instead of
    failing after the encounter is already saved."""
    from soa_builder.web.routers import schedule_timelines as timelines_router

    real_create = timelines_router.create_schedule_timeline

    def _lose_the_race(sid, payload):
        real_create(sid, payload)  # the other request wins
        raise HTTPException(400, "Only one main_timeline can exist in a SOA")

    monkeypatch.setattr(timelines_router, "create_schedule_timeline", _lose_the_race)

    resp = _post(soa_id, "encounters", action="add", name="Day 1")

    assert resp.status_code == 303
    (main,) = _query(
        "SELECT schedule_timeline_uid FROM schedule_timelines"
        " WHERE soa_id=? AND main_timeline=1",
        (soa_id,),
    )
    assert _query(
        "SELECT member_of_timeline FROM instances WHERE soa_id=?", (soa_id,)
    ) == [main]


def test_wizard_saves_no_encounter_when_the_timeline_cannot_be_made(
    monkeypatch, soa_id
):
    from soa_builder.web.routers import schedule_timelines as timelines_router

    def _fail(*a, **k):
        raise HTTPException(400, "Schedule Timeline name is required")

    monkeypatch.setattr(timelines_router, "create_schedule_timeline", _fail)

    _post(soa_id, "encounters", action="add", name="Day 1")

    assert _query("SELECT 1 FROM visit WHERE soa_id=?", (soa_id,)) == []
