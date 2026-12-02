"""create_soa_record checks for a duplicate study_id, then inserts.
Two requests can both pass the check; the second insert then hits the
unique index and must still be reported as a duplicate, not a 500."""

import sqlite3
import uuid

import pytest

from soa_builder.web.services import studies


class _MissesTheCheck:
    """Connection whose duplicate check finds nothing, as when another
    request inserts the same study_id between check and insert."""

    def __init__(self, conn):
        self._conn = conn

    def cursor(self):
        return _Cursor(self._conn.cursor())

    def __getattr__(self, name):
        return getattr(self._conn, name)


class _Cursor:
    def __init__(self, cur):
        self._cur = cur
        self._skip = False

    def execute(self, sql, params=()):
        self._skip = sql.startswith("SELECT 1 FROM soa WHERE study_id")
        return self if self._skip else self._cur.execute(sql, params)

    def fetchone(self):
        return None if self._skip else self._cur.fetchone()

    def __getattr__(self, name):
        return getattr(self._cur, name)


def test_racing_duplicate_study_id_raises_duplicate_error(monkeypatch):
    study_id = f"RACE-{uuid.uuid4().hex[:10]}"
    studies.create_soa_record("First", study_id)
    real_connect = studies._connect
    monkeypatch.setattr(studies, "_connect", lambda: _MissesTheCheck(real_connect()))

    with pytest.raises(studies.DuplicateStudyIdError):
        studies.create_soa_record("Second", study_id)


def test_other_integrity_errors_are_not_reported_as_duplicates(monkeypatch):
    real_connect = studies._connect

    class _Fails(_MissesTheCheck):
        def cursor(self):
            cur = super().cursor()
            real_execute = cur.execute

            def execute(sql, params=()):
                if sql.startswith("INSERT INTO soa"):
                    raise sqlite3.IntegrityError("NOT NULL constraint failed: soa.x")
                return real_execute(sql, params)

            cur.execute = execute
            return cur

    monkeypatch.setattr(studies, "_connect", lambda: _Fails(real_connect()))

    with pytest.raises(sqlite3.IntegrityError):
        studies.create_soa_record("Third", None)
