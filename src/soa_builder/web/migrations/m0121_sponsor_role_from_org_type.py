"""Give a sponsor StudyRole to studies that only typed their sponsor.

v1.8.0 reads the sponsor from the StudyRole coded C70793, no longer
from an organization typed C70793. For each stored study with exactly
one sponsor-typed organization and no sponsor role, add a "Sponsor"
role pointing at it. See services.sponsor_role, which bundle import
also uses for studies from older bundles.
"""

from ..db import _connect
from ..services.sponsor_role import (
    add_sponsor_role_from_org_type,
    record_sponsor_role_audit,
    studies_needing_sponsor_role,
)


def m0121_sponsor_role_from_org_type() -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        added = [
            add_sponsor_role_from_org_type(cur, soa_id)
            for soa_id in studies_needing_sponsor_role(cur)
        ]
        conn.commit()
    finally:
        conn.close()
    # Audit rows are written on their own connections, after commit.
    for entry in added:
        record_sponsor_role_audit(entry)
