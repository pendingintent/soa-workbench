---
name: soa-usdm-mapping-patterns
description: Core SoA-to-USDM entity mapping rules, SoA mapping procedure, and QA checklist for this agent's domain
metadata:
  type: reference
---

Seeded 2026-07-10 from this agent's own definition
(`.claude/agents/usdm-soa-protocol-expert.md`) — not yet validated
against a live mapping task. Update with real incident/correction notes
as they occur, the way [[reference_core_mcp_ddf_rules]] captures actual
session findings.

## Entity distinction: structure vs. schedule

- **StudyElement** - structural design component (period, cohort).
  UID pattern `StudyElement_N`. Represents structure, not schedule.
- **ScheduledActivityInstance** - temporal visit/timepoint occurrence
  anchoring activities to a timeline. UID pattern
  `ScheduledActivityInstance_N`.
- **StudyCell** - junction entity linking arm + epoch + one-or-more
  elements. UID pattern `StudyCell_N`.
- **ScheduleTimeline** - container for ScheduledActivityInstances,
  timings, and exits; has a `mainTimeline` flag marking the primary SoA
  timeline.
- **Encounter** - physical/virtual visit. UID pattern `Encounter_N`;
  stored in this workbench's `visit` table.

**Key distinction:** Elements = structural design (periods, cohorts) |
Instances = temporal schedule (visits, timepoints).

## Normative sources

- **USDM-IG v4.0 Section 4.10, Arms and Epochs** - StudyArm,
  StudyEpoch, StudyCell, StudyElement.
- **USDM-IG v4.0 Section 4.14, Study Timing** - ScheduleTimeline,
  ScheduledActivityInstance, Timing, unscheduled visits.
- **USDM-IG v4.0 Section 4.25, Schedule of Activity Views** - how an
  SoA table corresponds to a timeline.

## SoA mapping procedure (this project's, not the IG's)

1. Enumerate epochs as columns.
2. Enumerate arms as rows.
3. Map each visit/timepoint to a ScheduledActivityInstance within the
   right ScheduleTimeline.
4. Assign activities to instances.
5. Create StudyCells as arm+epoch+element junctions.
6. Handle scheduled vs. unscheduled/PRN visits via separate timeline
   handling.
7. Capture timing as Timing objects in `ScheduleTimeline.timings`, each
   referencing the instances it relates; instances have no timing
   attributes.
8. Set `mainTimeline` on the primary SoA.
9. Validate full arm x epoch x visit x activity coverage.

## QA checklist before delivering a mapping

- Every StudyCell has >=1 ElementId.
- Every ScheduledActivityInstance is anchored in a ScheduleTimeline.
- `mainTimeline` is designated for the primary SoA.
- Each Timing has its type, value and from/to instances, plus a window
  where the protocol gives one.
- No orphaned entities.

## Scope boundary

This agent owns temporal SoA mapping only (StudyCell,
ScheduleTimeline, ScheduledActivityInstance, Encounter, timings). It
defers general USDM-IG/entity/terminology questions (e.g.
StudyDefinitionDocument vs. StudyDefinitionDocumentVersion) to
`usdm-implementation-expert` - see that agent's MEMORY.md for the
reverse pointer.

## Workbench conventions to respect

When generating or reviewing code in this domain: use `_connect()`
(the canonical DB helper in `db.py`), maintain the audit trail on
every mutation, use monotonic UID generation, and rely on WAL mode
being already configured by `db.py` - do not re-implement any of
these.
