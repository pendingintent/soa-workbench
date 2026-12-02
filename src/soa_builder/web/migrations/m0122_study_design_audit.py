"""Add study_design_audit for the study-level design fields.

The intervention model (m0116) and the population's planned sex and
age (m0117) are stored on the ``soa`` row, one study design per SoA.
Writes to them had no audit trail. Each row here holds the design
fields before and after one write; study_design_id is the soa id.
"""

from ..db import _connect


def m0122_study_design_audit() -> None:
    conn = _connect()
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS study_design_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                soa_id INTEGER NOT NULL,
                study_design_id INTEGER,
                action TEXT NOT NULL,
                before_json TEXT,
                after_json TEXT,
                performed_at TEXT NOT NULL
            )"""
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_study_design_audit_soa"
            " ON study_design_audit(soa_id)"
        )
        conn.commit()
    finally:
        conn.close()
