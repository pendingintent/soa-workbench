#!/usr/bin/env python3
from typing import List, Dict, Any
from soa_builder.web.db import _connect
from soa_builder.web.utils import _nz
from .usdm_utils import (
    RULE_SLOTS,
    _get_transition_end_rule,
    _get_transition_start_rule,
    embed_transition_rule,
    transition_rule_first_owners,
)


def build_usdm_elements(soa_id: int) -> List[Dict[str, Any]]:
    """
    Build USDM Elements-Output objects for the given SOA

    USDM Elements-Output (subset):
        - id: string
        - extensionAttributes?: string[]
        - name: string
        - label?: string
        - description?: string
        - transitionStartRule?: {}
        - transitionEndRule?: {}
        - studyInterventionIds?: string[]
        - notes?: string[]
        - instanceType: "StudyElement"

    """
    conn = _connect()
    try:
        out = _build_elements(conn.cursor(), soa_id)
        # Persist any embedded copy uids allocated while building.
        conn.commit()
        return out
    finally:
        # On an error the uncommitted allocations are rolled back
        # and the write lock released, not held until garbage
        # collection.
        conn.close()


def _build_elements(cur: Any, soa_id: int) -> List[Dict[str, Any]]:
    cur.execute(
        "SELECT id,name,label,description,element_id,testrl,teenrl"
        " FROM element WHERE soa_id=? ORDER BY order_index",
        (soa_id,),
    )
    rows = cur.fetchall()

    # Fetch all element_intervention rows in one query to avoid N+1
    row_ids = [r[0] for r in rows]
    iv_map: Dict[int, List[str]] = {}
    if row_ids:
        placeholders = ",".join("?" * len(row_ids))
        cur.execute(
            f"SELECT element_id, intervention_uid FROM element_intervention"
            f" WHERE soa_id=? AND element_id IN ({placeholders})"
            f" ORDER BY element_id, order_index, id",
            [soa_id] + row_ids,
        )
        for eid, iuid in cur.fetchall():
            iv_map.setdefault(eid, []).append(iuid)

    first_owners = transition_rule_first_owners(cur, soa_id)
    out: List[Dict[str, Any]] = []

    for r in rows:
        row_id, name, label, description, element_id, testrl, teenrl = (
            r[0],
            r[1],
            r[2],
            r[3],
            r[4],
            r[5],
            r[6],
        )
        intervention_ids = iv_map.get(row_id, [])

        transition_start_rule_obj, transition_end_rule_obj = (
            embed_transition_rule(cur, soa_id, rule, element_id, slot, first_owners)
            for rule, slot in zip(
                (
                    _get_transition_start_rule(soa_id, testrl),
                    _get_transition_end_rule(soa_id, teenrl),
                ),
                RULE_SLOTS,
            )
        )

        element = {
            "id": element_id,
            "extensionAttributes": [],
            "name": name,
            "label": _nz(label),
            "description": _nz(description),
            "transitionStartRule": transition_start_rule_obj or None,
            "transitionEndRule": transition_end_rule_obj or None,
            "studyInterventionIds": intervention_ids,
            "notes": [],
            "instanceType": "StudyElement",
        }
        out.append(element)
    return out


if __name__ == "__main__":
    import argparse
    import json
    import logging
    import sys

    logger = logging.getLogger("usdm.generate_elements")

    parser = argparse.ArgumentParser(description="Export USDM Elements for a SOA.")
    parser.add_argument("soa_id", type=int, help="SOA id to export Elements for")
    parser.add_argument(
        "-o", "--output", default="-", help="Output file path or '-' for stdout"
    )
    parser.add_argument("--indent", type=int, default=2, help="JSON indent")
    args = parser.parse_args()

    try:
        elements = build_usdm_elements(args.soa_id)
    except Exception:
        logger.exception("Failed to build Elements for soa_id=%s", args.soa_id)
        sys.exit(1)

    payload = json.dumps(elements, indent=args.indent)
    if args.output in ("-", "/dev/stdout"):
        sys.stdout.write(payload + "\n")
    else:
        with open(args.output, "w", encoding="utf-8") as f:
            f.write(payload + "\n")
