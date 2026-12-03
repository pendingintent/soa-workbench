"""Add global_uid_counter for uids numbered across the workbench.

uid_counter numbers uids per study. Custom concept groups have no
soa_id and are numbered across the workbench (ConceptGroup_N), so
they need a counter keyed on the prefix alone (issue #437). The
counter starts from the uids in use the first time it is drawn from,
so the migration only creates the table.
"""

from ..db import _connect


def m0123_global_uid_counter() -> None:
    conn = _connect()
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS global_uid_counter (
                prefix TEXT NOT NULL PRIMARY KEY,
                next_n INTEGER NOT NULL
            )"""
        )
        conn.commit()
    finally:
        conn.close()
