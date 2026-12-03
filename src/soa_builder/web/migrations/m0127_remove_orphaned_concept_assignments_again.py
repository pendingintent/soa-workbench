"""Remove DSS and CRF assignments of removed concepts, again (#449).

Until #449, removing a concept group from an activity, or deleting a
group, left the DSS and CRF assignments of the concepts it removed.
m0126 cleared the leftovers that existed when it ran; this runs the
same clean-up for ones left since. Idempotent.
"""

from .m0126_remove_orphaned_concept_assignments import (
    m0126_remove_orphaned_concept_assignments,
)


def m0127_remove_orphaned_concept_assignments_again() -> None:
    m0126_remove_orphaned_concept_assignments()
