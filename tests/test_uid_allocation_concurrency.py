"""UID allocation must stay unique when two exports run at once.

A USDM export allocates uids (embedded TransitionRule/GeographicScope
copies, their Code/AliasCode ids) and records them in uid_counter and
embedded_copy_uid. Python's sqlite3 runs the SELECTs before a
connection's first write in autocommit, so another connection can
commit between a read and the write that follows it. The allocators
must not hand out the same number twice, and must not fail with a
UNIQUE error when another export recorded the same copy first.
"""

import threading

from fastapi.testclient import TestClient

from soa_builder.web import utils
from soa_builder.web.app import app
from soa_builder.web.db import _connect

client = TestClient(app)

PREFIX = "TransitionRule_"


def _new_soa(name: str) -> int:
    return client.post("/soa", json={"name": name}).json()["id"]


def test_counter_never_hands_out_a_number_twice():
    soa_id = _new_soa("Counter race")
    seed = lambda: 0  # noqa: E731
    conn_a = _connect()
    conn_b = _connect()
    try:
        # Seed the counter, committed.
        utils._next_uid_from_counter(conn_a.cursor(), soa_id, PREFIX, seed)
        conn_a.commit()

        # Export A allocates and keeps its transaction open.
        uid_a = utils._next_uid_from_counter(conn_a.cursor(), soa_id, PREFIX, seed)

        # Export B allocates meanwhile; it must wait for A's commit and
        # then take the next number, not the one A holds.
        result = {}

        def _b():
            cur = conn_b.cursor()
            result["uid"] = utils._next_uid_from_counter(cur, soa_id, PREFIX, seed)
            conn_b.commit()

        worker = threading.Thread(target=_b)
        worker.start()
        worker.join(timeout=0.5)  # B is now blocked on A's write lock
        conn_a.commit()
        worker.join(timeout=10)
        assert not worker.is_alive()

        assert result["uid"] != uid_a
    finally:
        conn_a.close()
        conn_b.close()


def test_copy_recorded_by_another_export_is_reused(monkeypatch):
    """Another export records the same (owner, slot, source) copy
    between this export's lookup and its insert."""
    soa_id = _new_soa("Copy race")
    winner = "TransitionRule_90"

    def _allocate_after_rival(cur, sid):
        rival = _connect()
        try:
            rival.execute(
                "INSERT INTO embedded_copy_uid"
                " (soa_id, owner_uid, slot, source_uid, copy_uid)"
                " VALUES (?, 'Encounter_2', 'transitionStartRule',"
                " 'TransitionRule_1', ?)",
                (sid, winner),
            )
            rival.commit()
        finally:
            rival.close()
        return "TransitionRule_91"

    monkeypatch.setitem(utils._EMBEDDED_COPY_ALLOCATORS, PREFIX, _allocate_after_rival)
    conn = _connect()
    try:
        uid = utils.get_embedded_copy_uid(
            conn.cursor(),
            soa_id,
            "Encounter_2",
            "transitionStartRule",
            "TransitionRule_1",
        )
        conn.commit()
    finally:
        conn.close()

    assert uid == winner


def test_claim_taken_by_another_owner_falls_back_to_a_copy():
    """Two owners racing to claim the stored uid: the loser gets its
    own copy uid instead of a UNIQUE error."""
    soa_id = _new_soa("Claim race")
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO embedded_copy_uid"
            " (soa_id, owner_uid, slot, source_uid, copy_uid)"
            " VALUES (?, 'StudyElement_1', 'transitionStartRule',"
            " 'TransitionRule_1', 'TransitionRule_1')",
            (soa_id,),
        )
        real_execute = cur.execute
        state = {"hid": False}

        class _Cur:
            """Hide the rival claim from the claim check only, as if it
            were committed just after that check ran."""

            def __getattr__(self, name):
                return getattr(cur, name)

            def execute(self, sql, args=()):
                if "SELECT 1 FROM embedded_copy_uid" in sql and not state["hid"]:
                    state["hid"] = True
                    return real_execute("SELECT 1 WHERE 0")
                return real_execute(sql, args)

        uid = utils.get_embedded_copy_uid(
            _Cur(),
            soa_id,
            "Encounter_1",
            "transitionStartRule",
            "TransitionRule_1",
            claim=True,
        )
        conn.commit()
    finally:
        conn.close()

    assert uid.startswith(PREFIX)
    assert uid != "TransitionRule_1"


def test_source_does_not_use_returning():
    """RETURNING needs SQLite 3.35+, and nothing pins the SQLite that
    Python links (e.g. Debian bullseye ships 3.34). Allocation must
    work without it; the race above is covered by the write lock the
    UPDATE takes before the SELECT reads the new value."""
    import re
    from pathlib import Path

    src = Path(__file__).resolve().parents[1] / "src"
    offenders = [
        str(p.relative_to(src))
        for p in src.rglob("*.py")
        if re.search(r"\bRETURNING\b", p.read_text(encoding="utf-8"))
    ]
    assert offenders == []
