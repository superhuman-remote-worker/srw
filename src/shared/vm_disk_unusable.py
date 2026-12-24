"""The refusal to start a VM whose disk was used and cannot be used now.

The VM controller answers a create with it, and the orchestrator shows it on the
Job's and the Session's page.
"""

DISK_UNUSABLE = "disk_unusable"

# No full stop: the Job's page puts it into a longer text.
DISK_UNUSABLE_TEXT = (
    "The disk of this VM can't be used: its storage volume is gone. "
    "An operator has to look at it before the VM can start"
)
