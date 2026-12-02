"""Create and update the root ``soa`` row (issue #382).

Shared by the index-page form (``POST /ui/soa/create``), the JSON API
(``POST /soa``), the edit-page metadata form and the setup wizard, so
the study_id uniqueness rule is enforced in one place.
"""

import logging
import sqlite3

from datetime import datetime
from datetime import timezone
from typing import Optional

from ..db import _connect

logger = logging.getLogger(__name__)


# Study-level design fields stored on the ``soa`` row (one study
# design per SoA): the intervention model (m0116) and the population's
# planned sex and age (m0117). Freezes capture them, rollback restores
# them and every write to them is audited.
STUDY_DESIGN_COLUMNS = (
    "intervention_model_code",
    "intervention_model_decode",
    "intervention_model_version",
    "planned_sex",
    "planned_age_min",
    "planned_age_max",
    "planned_age_unit_code",
    "planned_age_unit_decode",
    "planned_age_unit_version",
    "planned_age_is_approximate",
)


def read_study_design(cur, soa_id: int) -> Optional[dict]:
    """Return {column: value} for STUDY_DESIGN_COLUMNS, or None when
    the SoA does not exist."""
    cur.execute(
        f"SELECT {', '.join(STUDY_DESIGN_COLUMNS)} FROM soa WHERE id=?",
        (soa_id,),
    )
    row = cur.fetchone()
    return dict(zip(STUDY_DESIGN_COLUMNS, row)) if row else None


class DuplicateStudyIdError(ValueError):
    """Another study already uses this study_id."""


class MissingStudyIdError(ValueError):
    """A study_id is required but none is set or supplied."""


def _clean(value: Optional[str]) -> Optional[str]:
    return (value or "").strip() or None


def _is_study_id_conflict(exc: sqlite3.IntegrityError) -> bool:
    """True when the error is the unique study_id index."""
    return "UNIQUE" in str(exc) and "study_id" in str(exc)


def create_soa_record(
    name: str,
    study_id: Optional[str] = None,
    study_label: Optional[str] = None,
    study_description: Optional[str] = None,
) -> int:
    """Insert a study and return its id.

    Raises DuplicateStudyIdError when a non-blank study_id is taken.
    """
    clean_study_id = _clean(study_id)
    conn = _connect()
    try:
        cur = conn.cursor()
        if clean_study_id:
            cur.execute("SELECT 1 FROM soa WHERE study_id=?", (clean_study_id,))
            if cur.fetchone():
                raise DuplicateStudyIdError("study_id already exists")
        try:
            cur.execute(
                "INSERT INTO soa (name, created_at, study_id, study_label,"
                " study_description) VALUES (?,?,?,?,?)",
                (
                    name,
                    datetime.now(timezone.utc).isoformat(),
                    clean_study_id,
                    _clean(study_label),
                    _clean(study_description),
                ),
            )
        except sqlite3.IntegrityError as exc:
            # Another request took the study_id after the check above.
            if clean_study_id and _is_study_id_conflict(exc):
                raise DuplicateStudyIdError("study_id already exists") from exc
            raise
        conn.commit()
        return cur.lastrowid
    finally:
        conn.close()


def update_soa_record(
    soa_id: int,
    name: Optional[str],
    study_id: Optional[str],
    study_label: Optional[str],
    study_description: Optional[str],
) -> None:
    """Update a study's metadata.

    A blank study_id keeps the current one. Raises
    DuplicateStudyIdError when the study_id belongs to another study
    and MissingStudyIdError when the study would be left without one.
    """
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute("SELECT study_id FROM soa WHERE id=?", (soa_id,))
        row = cur.fetchone()
        current_study_id = row[0] if row else None
        new_study_id = _clean(study_id) or current_study_id
        if not new_study_id:
            raise MissingStudyIdError("study_id is required")
        cur.execute(
            "SELECT 1 FROM soa WHERE study_id=? AND id<>?",
            (new_study_id, soa_id),
        )
        if cur.fetchone():
            raise DuplicateStudyIdError("study_id already exists")
        try:
            cur.execute(
                "UPDATE soa SET name=?, study_id=?, study_label=?,"
                " study_description=? WHERE id=?",
                (
                    _clean(name),
                    new_study_id,
                    _clean(study_label),
                    _clean(study_description),
                    soa_id,
                ),
            )
        except sqlite3.IntegrityError as exc:
            if _is_study_id_conflict(exc):
                raise DuplicateStudyIdError("study_id already exists") from exc
            raise
        conn.commit()
    finally:
        conn.close()
