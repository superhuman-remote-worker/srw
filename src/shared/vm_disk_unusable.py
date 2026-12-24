"""The refusal to start a VM whose disk was used and cannot be used now.

The VM controller answers a create with it, and the orchestrator shows it on the
Job's and the Session's page.
"""

DISK_UNUSABLE = "disk_unusable"

DISK_UNUSABLE_TEXT = (
    "The disk of this VM can't be used. It may still hold files, so it was not "
    "replaced. An operator has to look at it before the VM can start."
)
