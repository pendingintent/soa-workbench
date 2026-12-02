"""Shared lookups for the SDTM Trial Design domain generators.

The USDM-to-SDTM source for each variable follows the CDISC mapping
file ``sdtm_mapping.xlsx`` (USDM v4.0.0 to SDTMIG v3.4) and the USDM
Implementation Handbook 1, section 4.3.
"""

import sqlite3

from soa_builder.web.utils import sponsor_org_uid


def first_text(*values) -> str:
    """Return the first value that is a non-blank string, else ''."""
    for value in values:
        if value is not None and str(value).strip():
            return str(value).strip()
    return ""


def sponsor_study_id(cur: sqlite3.Cursor, soa_id: int) -> str:
    """Return STUDYID: the sponsor StudyIdentifier text.

    The mapping takes StudyIdentifier.text where the identifier's scope
    is the organization of the sponsor StudyRole (USDM v4 DDF00172).
    The fallbacks mirror ``build_usdm_study_identifiers``, which
    derives the sponsor identifier from ``soa.study_id``: so
    ``soa.study_id`` comes next, then the first identifier (which may
    be a registry number such as an NCT), then ``soa.name``.
    """
    sponsor_uid = sponsor_org_uid(cur, soa_id)
    cur.execute(
        "SELECT text, scope_org_uid FROM study_identifier"
        " WHERE soa_id=? ORDER BY order_index, id",
        (soa_id,),
    )
    identifiers = cur.fetchall()
    for text, scope_org_uid in identifiers:
        if sponsor_uid and scope_org_uid == sponsor_uid and first_text(text):
            return first_text(text)
    cur.execute("SELECT study_id, name FROM soa WHERE id=?", (soa_id,))
    row = cur.fetchone()
    study_id, name = row if row else (None, None)
    first_identifier = identifiers[0][0] if identifiers else None
    return first_text(study_id, first_identifier, name)


def main_timeline_uid(cur: sqlite3.Cursor, soa_id: int) -> str:
    """Return the schedule_timeline_uid flagged as main, or ''."""
    cur.execute(
        "SELECT schedule_timeline_uid FROM schedule_timelines"
        " WHERE soa_id=? AND main_timeline=1"
        " ORDER BY order_index, id LIMIT 1",
        (soa_id,),
    )
    row = cur.fetchone()
    return row[0] if row else ""


# SDTMIG v3.4 lengths: TE/TA ETCD is at most 8 characters and ARMCD at
# most 20. Both are keys (STUDYID+ETCD in TE, STUDYID+ARMCD+TAETORD in
# TA), so they must also be unique.
ETCD_MAX_LENGTH = 8
ARMCD_MAX_LENGTH = 20


def unique_codes(sources, max_length: int) -> dict:
    """Map each key to a code from its text: cut to max_length and made
    unique (ignoring case) by replacing the tail with 2, 3, ...

    ``sources`` is an ordered iterable of (key, text); the first holder
    of a code keeps it, so the result is the same on every run.
    """
    codes = {}
    used: set[str] = set()
    for key, text in sources:
        base = text[:max_length]
        code = base
        suffix = 2
        while code.upper() in used:
            tail = str(suffix)
            code = base[: max_length - len(tail)] + tail
            suffix += 1
        used.add(code.upper())
        codes[key] = code
    return codes


def element_codes(cur: sqlite3.Cursor, soa_id: int) -> dict:
    """ETCD per element row id: StudyElement/@label, falling back to
    @name, unique within the study and at most 8 characters."""
    cur.execute(
        "SELECT id, label, name FROM element WHERE soa_id=? ORDER BY order_index, id",
        (soa_id,),
    )
    return unique_codes(
        ((row_id, first_text(label, name)) for row_id, label, name in cur.fetchall()),
        ETCD_MAX_LENGTH,
    )


def arm_codes(cur: sqlite3.Cursor, soa_id: int) -> dict:
    """ARMCD per arm uid: StudyArm/@label, falling back to @name,
    unique within the study and at most 20 characters."""
    cur.execute(
        "SELECT arm_uid, label, name FROM arm WHERE soa_id=? ORDER BY order_index, id",
        (soa_id,),
    )
    return unique_codes(
        ((uid, first_text(label, name)) for uid, label, name in cur.fetchall()),
        ARMCD_MAX_LENGTH,
    )
