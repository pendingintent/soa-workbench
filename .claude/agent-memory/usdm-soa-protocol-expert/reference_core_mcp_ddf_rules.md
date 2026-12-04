---
name: reference-core-mcp-ddf-rules
description: Where real DDF CORE conformance rule text does (and does not) live, and the core-mcp tool availability gap observed 2026-07-07
metadata:
  type: reference
---

## core-mcp tool availability gap
As of 2026-07-07, `.mcp.json` in soa-workbench configures a `core-mcp`
server (`uv --directory ../core-mcp-server run core-mcp`,
`CORE_DIR=../cdisc-rules-engine`; sibling checkouts), but
this agent's actual tool list did not include any `mcp__core-mcp__*`
functions (no `list_rule_sets`, `list_rules`, `search_rules`,
`get_rule_details`) — only `mcp__soa-workbench__*` tools were present.
`ListMcpResourcesTool(server="core-mcp")` returned no resources.

**Why:** Tool exposure depends on how the invoking session/agent was
configured, not just what's in `.mcp.json`. Presence in `.mcp.json` does
not guarantee the tools are callable in a given subagent invocation.

**How to apply:** Before promising to run core-mcp queries, check the
actual available function list first. If core-mcp tools are genuinely
absent, say so explicitly rather than fabricating rule IDs — do not
silently fall back to guessing DDF##### rule content.

## Where DDF rule catalogs do NOT live
- `files/USDM-IG_v4.pdf` —
  full-text extracted via `pdftotext -layout` and grepped for
  `DDF[0-9]{3,6}`: zero matches. The IG explicitly states "CDISC USDM
  Conformance Rule Specifications" are a **separate deliverable**, not
  embedded in the IG PDF (see IG text near "Conformance rules are an
  integral part of CDISC foundational standards...").
- `cdisc-json-validation`
  submodule — only contains USDM API JSON schemas
  (`schema/USDM_API_v*.json`) and a validation notebook; no rule
  text/descriptions/severity.

## Where a real DDF rule was found (single instance, not SoA-scoped)
`src/usdm/generate_study_identifiers.py` line 19 has a code comment
"Matches DDF00005: type.code = C70793 AND type.codeSystem =
http://www.cdisc.org" — this is about StudyIdentifier/Organization
(Clinical Study Sponsor), not a Schedule-of-Activities entity. It's a
genuine verified DDF rule ID embedded as implementation commentary, but
out of scope for SoA-focused rule catalogs.

## Where real DDF/CORE rule definitions likely DO live (outside soa-workbench scope)
Not used for the 2026-07-07 SoA validation-rules task because the user
scoped fallback material strictly to the soa-workbench repo, but noted
for future reference if scope is widened with user permission
(paths are sibling checkouts of this repo):
- `../cdisc-rules-engine` (`CORE_DIR` for
  core-mcp) — has `resources/cache/ddfct-*.pkl` (DDF *controlled
  terminology* caches, not rule definitions) and scattered
  `tests/resources/CoreIssue*/DDF00015_*.yaml` fixtures (individual
  test fixtures, not a full catalog).
- `../verisianHQ/core-contributor/rules/` — has
  many `CORE-0000NN` directories, but that ID namespace is CORE
  contributor issue-tracking numbers, not DDF##### rule IDs — would
  need inspection to confirm content before trusting.

## CONFIRMED authoritative DDF CORE rule catalog (used 2026-07-07, scope
widened with explicit coordinator approval)
`../DDF-RA/Deliverables/RULES/USDM_CORE_Rules.xlsx`
— single sheet `Version 3.0 and 4.0 CORE rules`, 259 data rows (260
incl. header). This IS the real, current DDF-RA rule catalog covering
both USDM v3.0 and v4.0 in one file.
- Columns (in order): `Textual statement of rule`, `Warning/Error`,
  `Entity(ies) to which the rule applies`, `Attributes within the
  entity(ies) to which the rule applies`, `Version 3.0` (Y/N),
  `Version 4.0` (Y/N), `Final CORE Rule ID` (e.g. `DDF00081`),
  `Check_ID` (e.g. `CHK0001`).
- Workbook metadata: created 2024-06-18, last modified 2025-05-28,
  creator "Berber Snoeijer" (DDF-RA rules author).
- Read with `openpyxl.load_workbook(..., data_only=True,
  read_only=True)` from the soa-workbench venv
  (`source .venv/bin/activate`;
  openpyxl/pandas already installed there) — no need for a separate
  install.
- The `Entity(ies)` column is a comma-separated string (e.g.
  `"ScheduledActivityInstance, ScheduledDecisionInstance"`); split on
  `,` and strip to match against a target class set.
- Filtering to the 17-class SoA entity list (ScheduleTimeline,
  ScheduledActivityInstance, ScheduledDecisionInstance,
  ScheduleTimelineExit, Timing, Encounter, Activity, StudyEpoch,
  StudyArm, StudyElement, StudyCell, TransitionRule, Condition,
  BiomedicalConcept, BiomedicalConceptProperty,
  BiomedicalConceptSurrogate, ResponseCode) yielded **79 matching
  rules**. Per-entity counts: Activity 13 (incl. multi-entity rows),
  Encounter 15, StudyEpoch 6, BiomedicalConcept 2,
  BiomedicalConceptProperty 1, Condition 7, ScheduledActivityInstance
  10, ScheduledDecisionInstance 6, ScheduleTimeline 3, StudyArm 3,
  StudyCell 8, StudyElement 3, Timing 13. 65/79 apply in v4.0 (`Version
  4.0` = Y); 14/79 are v3.0-only (deprecated by v4.0) or otherwise not
  flagged Y for v4.0 — always check that column before citing a rule
  as v4.0-applicable.
- **No standalone rows exist for** `ScheduleTimelineExit`,
  `TransitionRule`, `BiomedicalConceptSurrogate`, or `ResponseCode` as
  an `Entity(ies)` value — they only appear as *attribute names* on
  other entities' rules (e.g. `ScheduleTimeline.exits` in DDF00108,
  `ScheduledActivityInstance.timelineExit` in DDF00008/037/102,
  `Activity.bcSurrogates` in DDF00075/160, `StudyElement/Encounter
  .transitionStartRule/transitionEndRule` in DDF00078 which is v3.0
  only). Confirmed via full case-insensitive text search across all
  259 rows for "exit", "transition", "surrogate", "response" — no
  hits beyond these attribute-level mentions.
- Sibling files in the same directory, inspected but NOT used as the
  primary source (superseded/supplementary):
  - `USDM_CORE_Rules_Changes.xlsx` — per-release changelog (11 sheets,
    one per version bump e.g. "Changes release 3.13 -> 4.0"); useful
    for provenance/history of a specific rule but not a current
    catalog.
  - `USDM_V3.0/USDM_CORE_Rules_v3.0_Final.xlsx` — frozen v3.0/3.9
    snapshot (sheet `Version 3.0 and 3.9 CORE rules`, last modified
    2024-12-04), superseded by the combined v3.0+v4.0 file above.
