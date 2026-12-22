---
name: USDM Scheduling Entities — ScheduledInstance, ScheduledActivityInstance, ScheduledDecisionInstance
description: Confirmed USDM-IG v4 rules for the timeline scheduling class hierarchy, including all attributes, cardinalities, and branching mechanics
type: reference
---

# Source
USDM-IG v4.0 Final (2025-06-03), Section 4.14 (pp. 26-31) and Section 5 Data Dictionary (pp. 83-85, 98)

---

## Class Hierarchy

ScheduledInstance (abstract base, NCI C201299)
  ├── ScheduledActivityInstance (NCI C201350)
  └── ScheduledDecisionInstance (NCI C201351)

Both concrete classes inherit all attributes from ScheduledInstance.

---

## ScheduledInstance (abstract parent)

Attributes (inherited by both subtypes):
- id: string
- name: string (C207455)
- description: string (C207453) [0..1]
- label: string (C207454) [0..1]
- defaultCondition: ScheduledInstance [0..1] — identifies the default condition within a scheduled instance
- epoch: StudyEpoch [0..1] — the study epoch associated with this instance

---

## ScheduledActivityInstance (C201350)

Definition: "A scheduled occurrence of an activity event."

Own attributes (beyond inherited):
- activities: Activity [0..*] — set of activities associated with this instance
- encounter: Encounter [0..1] — the subject encounter associated with this instance
- timeline: ScheduleTimeline [0..1] — an instance of a scheduled timeline related to this instance
- timelineExit: ScheduleTimelineExit [0..1] — the exit from a timeline related to this instance

NCI preferred term: "Scheduled Activity Instance"
Inherited from ScheduledInstance: id, name, description, label, defaultCondition, epoch

---

## ScheduledDecisionInstance (C201351)

Definition: "A scheduled occurrence of a decision event."

Own attributes (beyond inherited):
- conditionAssignments: ConditionAssignment [1..*] — MANDATORY, the set of condition assignments associated with this decision instance

NCI preferred term: "Scheduled Decision Instance"
Inherited from ScheduledInstance: id, name, description, label, defaultCondition, epoch

KEY RULE: conditionAssignments has cardinality 1..* — at least one ConditionAssignment MUST be present.

---

## ConditionAssignment (NCI C201335)

Definition: "An allotting or appointment to a condition or set of conditions that are to be met in order to make a logical decision."

Attributes:
- id: string
- condition: string (C47953) — "A logical condition; an assumption on which rests the validity or effect of something else."
- conditionTarget: ScheduledInstance [1] — MANDATORY, exactly one; identifies the scheduled instance associated with the condition assignment

NCI preferred term: "Condition Assignment"

KEY RULE: conditionTarget cardinality is exactly 1 — every ConditionAssignment MUST point to exactly one ScheduledInstance (either a ScheduledActivityInstance or ScheduledDecisionInstance).

---

## ScheduleTimeline (NCI C201348)

Definition: "A chronological schedule of planned temporal events."

Attributes:
- id: string
- name: string (C201334)
- description: string (C201332) [0..1]
- label: string (C207530) [0..1]
- entryCondition: string (C201333) — "A logical evaluation on which rests the validity of entry into a schedule timeline."
- mainTimeline: Boolean (C201331) — "An indication as to whether the timeline or timeline component is part of the central or principal timeline."
- instances: ScheduledInstance [0..*] — the set of scheduled instances (activity or decision) associated with the timeline
- entry: ScheduledInstance [1] — MANDATORY, exactly one entry point
- exits: ScheduleTimelineExit [0..*]
- timings: Timing [0..*]

---

## ScheduleTimelineExit (NCI C201349)

Definition: "To go out of or leave the schedule timeline."
- id: string only
- Note: "It should be noted that the ScheduledTimelineExit instance does not perform any role other than marking the end of a timeline. It is linked from the last ScheduledActivityInstance instances in the timeline." (p.31)

---

## Timing (NCI C80484)

Definition: "The chronological relationship between temporal events."

Attributes:
- id: string
- name: string (C207584)
- description: string (C164648) [0..1]
- label: string (C207583) [0..1]
- type: Code (C201298) — timing type (before/after/fixed reference); codelist C201264
- relativeToFrom: Code (C201297) — reference event used to define the temporal relationship; codelist C201265
- value: string (C201341) — the temporal value, formatted per ISO 8601
- valueLabel: string (C207585)
- windowLabel: string (C207586)
- windowLower: string (C201342)
- windowUpper: string (C201343)
- relativeToScheduledInstance: ScheduledInstance [0..1]
- relativeFromScheduledInstance: ScheduledInstance [1] — MANDATORY

---

## Decisions and Branching Rules (Section 4.14, p.29)

From spec verbatim:
"Decisions and branching are handled using instances of the ScheduledDecisionInstance class within a timeline as shown in the following figure. Each decision point can handle multiple conditions; for example, simple yes/no decisions as well as a complex switch with multiple paths. Each possible route is set up with an associated destination. For switches, there should be a 'default' condition specified for the case when none of the other conditions are satisfied."

"Descriptions of the decision and pointer are defined using the conditionAssignment class. This class includes 2 attributes: a description of a condition and the reference to the target instance of the scheduledActivityInstance class that it points to once this condition is met—for example: 'not reached cycle 12 and fulfilling eligibility to enter next cycle', 'ScheduledActivityInstance_2'."

KEY RULES:
1. Every ScheduledDecisionInstance MUST have at least one ConditionAssignment (cardinality 1..*).
2. For switch-type decisions (multiple paths), a "default" condition SHOULD be specified via the defaultCondition attribute (inherited from ScheduledInstance) for the case when none of the named conditions are satisfied.
3. Each ConditionAssignment points to exactly one ScheduledInstance as its conditionTarget.
4. The conditionTarget can be ANY ScheduledInstance (activity or decision), including a previous instance to create a cycle. It cannot be a ScheduleTimelineExit, which is not a ScheduledInstance; exits are reached through `ScheduledActivityInstance.timelineExit`.
5. ScheduledDecisionInstances can create cycles (loops) in the timeline — the conditionTarget may reference an earlier instance to repeat a sequence.

---

## UML Diagram Key (from Section 4.14 p.27)

In the USDM timeline diagrams:
- Grey circle = ScheduledActivityInstance
- Grey diamond = ScheduledDecisionInstance
- Anchor symbol = Timing (Fixed Reference)
- Arrow right = Timing (Before)
- Arrow left = Timing (After)
- Red circle E = Encounter
- Red circle Ep = Epoch
- Green circle A = Activity
- Green circle BC = BiomedicalConcept
- Green circle Pr = Procedure

---

## instanceType Values (for JSON serialization)

From project generators:
- ScheduledActivityInstance: instanceType = "ScheduledActivityInstance"
- ScheduledDecisionInstance: instanceType = "ScheduledDecisionInstance"
- ConditionAssignment: instanceType = "ConditionAssignment"

---

## Project Implementation Notes (soa-workbench)

- decision_instances table in SQLite stores: instance_uid, name, label, description, default_condition_uid, epoch_uid, member_of_timeline
- condition_assignment table stores: condition_assignment_uid, condition (text), condition_target_uid, decision_instance_uid, order_index
- _get_condition_assignments() in usdm_utils.py returns the conditionAssignments array
- Both instance types are collected together under ScheduleTimeline.instances in the final USDM JSON
