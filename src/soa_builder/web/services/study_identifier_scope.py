"""Scope legacy unscoped study identifiers to the sponsor.

Before v1.8.0 the study identifier form defaulted the scope to
"— none —" and stored an empty scope_org_uid, and the USDM export
re-scoped the first identifier to the sponsor at output time. The
v1.8.0 export emits stored rows as-is, so an unscoped row would
export with scopeId "" (an Organization reference to nothing) next to
a derived sponsor identifier. This repairs the stored rows instead.

Only the first unscoped row is given the sponsor scope, and only when
no identifier is sponsor-scoped yet: DDF00172 allows exactly one
sponsor identifier. Other unscoped rows are left for the user, with a
warning; the identifiers page shows them without an organization.

Used by migration m0130 for stored studies and by bundle import for
studies from older bundles (issue #473).
"""

import logging
from typing import Any, Dict, List

from ..audit import _record_study_identifier_audit
from ..utils import sponsor_org_uid

logger = logging.getLogger("soa_builder.web.services.study_identifier_scope")


def studies_with_unscoped_identifiers(cur) -> List[int]:
    """soa ids with a study identifier that has no scope organization."""
    cur.execute(
        "SELECT DISTINCT soa_id FROM study_identifier"
        " WHERE COALESCE(scope_org_uid, '') = '' ORDER BY soa_id"
    )
    return [row[0] for row in cur.fetchall()]


def scope_unscoped_identifiers(cur, soa_id: int) -> List[Dict[str, Any]]:
    """Give the study's first unscoped identifier the sponsor scope.

    Does nothing when the study has no sponsor (sponsor_org_uid is
    empty; the USDM validator reports DDF00201/00202) or already has
    a sponsor-scoped identifier. Unscoped rows that stay unscoped are
    logged.

    Runs in the caller's transaction. Returns the audit entries to
    record with record_scope_audit after commit.
    """
    cur.execute(
        "SELECT id, study_identifier_uid, text, scope_org_uid"
        " FROM study_identifier WHERE soa_id=? ORDER BY order_index, id",
        (soa_id,),
    )
    rows = cur.fetchall()
    unscoped = [row for row in rows if not (row[3] or "").strip()]
    if not unscoped:
        return []

    sponsor = sponsor_org_uid(cur, soa_id)
    if not sponsor:
        logger.warning(
            "SOA %s: no sponsor organization; study identifiers %s"
            " left without a scope",
            soa_id,
            ", ".join(row[1] for row in unscoped),
        )
        return []

    entries: List[Dict[str, Any]] = []
    if not any(row[3] == sponsor for row in rows):
        si_id, uid, text, old_scope = unscoped.pop(0)
        cur.execute(
            "UPDATE study_identifier SET scope_org_uid=? WHERE id=?",
            (sponsor, si_id),
        )
        entries.append(
            {
                "soa_id": soa_id,
                "si_id": si_id,
                "before": {
                    "study_identifier_uid": uid,
                    "text": text,
                    "scope_org_uid": old_scope or "",
                },
                "after": {
                    "study_identifier_uid": uid,
                    "text": text,
                    "scope_org_uid": sponsor,
                    "source": "scoped to the sponsor organization",
                },
            }
        )

    if unscoped:
        logger.warning(
            "SOA %s: study identifiers %s have no scope organization and"
            " the sponsor already has one (DDF00172); recreate them under"
            " the right organization",
            soa_id,
            ", ".join(row[1] for row in unscoped),
        )
    return entries


def record_scope_audit(entries: List[Dict[str, Any]]) -> None:
    """Write the audit rows for scope_unscoped_identifiers entries, on
    their own connections, after the caller committed."""
    for entry in entries:
        _record_study_identifier_audit(
            entry["soa_id"],
            "update",
            entry["si_id"],
            before=entry["before"],
            after=entry["after"],
        )
        logger.info(
            "SOA %s: scoped study identifier %s to %s",
            entry["soa_id"],
            entry["after"]["study_identifier_uid"],
            entry["after"]["scope_org_uid"],
        )
