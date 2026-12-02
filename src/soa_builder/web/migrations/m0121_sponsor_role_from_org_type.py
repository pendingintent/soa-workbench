"""Give a sponsor StudyRole to studies that only typed their sponsor.

Before v1.8.0 the sponsor was the organization typed C70793. USDM v4
identifies it by the StudyRole coded C70793 instead (DDF00172 scopes
the sponsor identifier to "the organization for the sponsor study
role"; DDF00201/00202 want one sponsor role with one organization),
and utils.sponsor_org_uid now reads only the role. A study saved
before that with a sponsor-typed organization and no sponsor role
would lose its sponsor identifier scope, SDTM STUDYID and TS SPONSOR.

For each such study with exactly one sponsor-typed organization, add
a "Sponsor" role coded C70793 (code, decode and version copied from
the organization's type code) whose organization is that one. A study
with several sponsor-typed organizations is ambiguous and is left for
the user, with a warning. The organization's type is not changed: the
organizations page flags it (DDF00200) for the user to re-type.
"""

import json
import logging

from ..audit import _record_role_audit
from ..db import _connect
from ..routers.roles import _next_role_uid
from ..utils import SPONSOR_ROLE_CODE, get_next_code_uid

logger = logging.getLogger("soa_builder.web.migrations.m0121")


def _studies_without_sponsor_role(cur) -> list:
    cur.execute(
        "SELECT DISTINCT o.soa_id FROM organization o"
        " JOIN code c ON c.code_uid = o.type_code_uid AND c.soa_id = o.soa_id"
        " WHERE c.code = ?"
        " AND NOT EXISTS ("
        "   SELECT 1 FROM role r JOIN code rc"
        "   ON rc.code_uid = r.code_uid AND rc.soa_id = r.soa_id"
        "   WHERE r.soa_id = o.soa_id AND rc.code = ?)",
        (SPONSOR_ROLE_CODE, SPONSOR_ROLE_CODE),
    )
    return [row[0] for row in cur.fetchall()]


def _add_sponsor_role(cur, soa_id: int) -> dict | None:
    cur.execute(
        "SELECT o.organization_uid, c.code, c.decode, c.code_system,"
        " c.code_system_version FROM organization o"
        " JOIN code c ON c.code_uid = o.type_code_uid AND c.soa_id = o.soa_id"
        " WHERE o.soa_id = ? AND c.code = ? ORDER BY o.order_index, o.id",
        (soa_id, SPONSOR_ROLE_CODE),
    )
    orgs = cur.fetchall()
    if len(orgs) != 1:
        logger.warning(
            "SOA %s: %d organizations typed sponsor and no sponsor role;"
            " add the sponsor StudyRole by hand",
            soa_id,
            len(orgs),
        )
        return None
    org_uid, code, decode, code_system, version = orgs[0]
    code_uid = get_next_code_uid(cur, soa_id)
    cur.execute(
        "INSERT INTO code (soa_id, code_uid, code, decode, code_system,"
        " code_system_version) VALUES (?,?,?,?,?,?)",
        (soa_id, code_uid, code, decode, code_system, version),
    )
    cur.execute(
        "SELECT COALESCE(MAX(order_index), 0) FROM role WHERE soa_id=?",
        (soa_id,),
    )
    order_index = (cur.fetchone()[0] or 0) + 1
    role_uid = _next_role_uid(cur, soa_id)
    cur.execute(
        "INSERT INTO role (soa_id, role_uid, name, code_uid, organization_ids,"
        " masking, order_index) VALUES (?,?,?,?,?,0,?)",
        (soa_id, role_uid, "Sponsor", code_uid, json.dumps([org_uid]), order_index),
    )
    return {
        "soa_id": soa_id,
        "role_id": cur.lastrowid,
        "after": {
            "role_uid": role_uid,
            "name": "Sponsor",
            "organization_ids": [org_uid],
            "source": "m0121: from the organization typed sponsor",
        },
    }


def m0121_sponsor_role_from_org_type() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        added = [
            added
            for soa_id in _studies_without_sponsor_role(cur)
            if (added := _add_sponsor_role(cur, soa_id))
        ]
        conn.commit()
    finally:
        conn.close()
    # Audit rows are written on their own connections, after commit.
    for row in added:
        _record_role_audit(row["soa_id"], "create", row["role_id"], after=row["after"])
        logger.info(
            "SOA %s: added sponsor role %s", row["soa_id"], row["after"]["role_uid"]
        )
