"""Scope legacy unscoped study identifiers to the sponsor (issue #473).

Before v1.8.0 the identifier form could store an empty scope, and the
export re-scoped the first identifier to the sponsor at output time.
v1.8.0 exports stored rows as-is, so give each study's first unscoped
identifier the sponsor organization. Must run after m0121, which adds
the sponsor role that sponsor_org_uid reads. See
services.study_identifier_scope, which bundle import also uses.
"""

from ..db import _connect
from ..services.study_identifier_scope import (
    record_scope_audit,
    scope_unscoped_identifiers,
    studies_with_unscoped_identifiers,
)


def m0130_scope_unscoped_study_identifiers() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        entries = [
            entry
            for soa_id in studies_with_unscoped_identifiers(cur)
            for entry in scope_unscoped_identifiers(cur, soa_id)
        ]
        conn.commit()
    finally:
        conn.close()
    # Audit rows are written on their own connections, after commit.
    record_scope_audit(entries)
