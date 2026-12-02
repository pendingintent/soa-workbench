"""Add the sponsor StudyRole for studies that only typed their sponsor.

Before v1.8.0 the sponsor was the organization typed C70793. USDM v4
identifies it by the StudyRole coded C70793 instead (DDF00172 scopes
the sponsor identifier to "the organization for the sponsor study
role"; DDF00201/00202 want one sponsor role with one organization),
and utils.sponsor_org_uid reads only the role. A study saved or
exported before that, with a sponsor-typed organization and no sponsor
role, would lose its sponsor identifier scope, SDTM STUDYID and TS
SPONSOR.

Used by migration m0121 for stored studies and by bundle import for
studies from older bundles.
"""

import json
import logging
from typing import Any, Dict, List, Optional

from ..audit import _record_role_audit
from ..routers.roles import _next_role_uid
from ..utils import SPONSOR_ROLE_CODE, get_next_code_uid

logger = logging.getLogger("soa_builder.web.services.sponsor_role")

_HAS_SPONSOR_ROLE = (
    "EXISTS (SELECT 1 FROM role r JOIN code rc"
    " ON rc.code_uid = r.code_uid AND rc.soa_id = r.soa_id"
    " WHERE r.soa_id = o.soa_id AND rc.code = ?)"
)


def studies_needing_sponsor_role(cur) -> List[int]:
    """soa ids with a sponsor-typed organization and no sponsor role."""
    cur.execute(
        "SELECT DISTINCT o.soa_id FROM organization o"
        " JOIN code c ON c.code_uid = o.type_code_uid AND c.soa_id = o.soa_id"
        f" WHERE c.code = ? AND NOT {_HAS_SPONSOR_ROLE}",
        (SPONSOR_ROLE_CODE, SPONSOR_ROLE_CODE),
    )
    return [row[0] for row in cur.fetchall()]


def add_sponsor_role_from_org_type(cur, soa_id: int) -> Optional[Dict[str, Any]]:
    """Add a "Sponsor" role for the study's one sponsor-typed
    organization, if it has no sponsor role yet.

    The role code (code, decode, version) is copied from the
    organization's type code. A study with several sponsor-typed
    organizations is ambiguous and is left for the user, with a
    warning. The organization's type is not changed: the organizations
    page flags it (DDF00200) for the user to re-type.

    Runs in the caller's transaction. Returns the audit entry to record
    with record_sponsor_role_audit after commit, or None.
    """
    cur.execute(
        "SELECT 1 FROM role r JOIN code rc"
        " ON rc.code_uid = r.code_uid AND rc.soa_id = r.soa_id"
        " WHERE r.soa_id = ? AND rc.code = ?",
        (soa_id, SPONSOR_ROLE_CODE),
    )
    if cur.fetchone():
        return None
    cur.execute(
        "SELECT o.organization_uid, c.code, c.decode, c.code_system,"
        " c.code_system_version FROM organization o"
        " JOIN code c ON c.code_uid = o.type_code_uid AND c.soa_id = o.soa_id"
        " WHERE o.soa_id = ? AND c.code = ? ORDER BY o.order_index, o.id",
        (soa_id, SPONSOR_ROLE_CODE),
    )
    orgs = cur.fetchall()
    if not orgs:
        return None
    if len(orgs) > 1:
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
            "source": "added from the organization typed sponsor",
        },
    }


def record_sponsor_role_audit(entry: Optional[Dict[str, Any]]) -> None:
    """Write the audit row for an add_sponsor_role_from_org_type entry,
    on its own connection, after the caller committed."""
    if not entry:
        return
    _record_role_audit(
        entry["soa_id"], "create", entry["role_id"], after=entry["after"]
    )
    logger.info(
        "SOA %s: added sponsor role %s", entry["soa_id"], entry["after"]["role_uid"]
    )
