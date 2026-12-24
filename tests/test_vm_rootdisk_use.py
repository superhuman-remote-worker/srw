"""Whose disk it is, as far as the VM records of its owner say."""

from __future__ import annotations

import pytest

from orchestrator.services.vm_rootdisk_use import (
    ROOTDISK_FOUND_KEY,
    names_the_disk,
    of_a_new_disk,
    of_the_vm_before,
)

X, Y = "disk-x", "disk-y"
RAN = {"vm_uid": "vm", "ssh_verified_at": 1.0}
NOT_YET = {"vm_uid": "vm", "ssh_verified_at": None}


def _kept(disk, **more):
    return {
        **RAN,
        "status": "deleted",
        "rootdisk": "kept",
        "rootdisk_pvc_uid": disk,
    } | more


FOUND = _kept(X, **{ROOTDISK_FOUND_KEY: True})


def _next(*before, **more):
    """The record of the VM after these."""
    return {"rootdisk_pvc_uid": X, **NOT_YET, **of_the_vm_before(*before), **more}


@pytest.mark.parametrize(
    ("records", "own"),
    [
        ([_kept(X)], True),
        ([_kept(Y)], None),
        ([FOUND], False),
        # An older record that names it does not outweigh the newest one.
        ([FOUND, _kept(X)], False),
        # The next VM has not run yet, and then it has.
        ([_next(FOUND)], False),
        ([_next(FOUND, ssh_verified_at=1.0)], True),
        ([_next(FOUND, registered_at="now")], True),
        # It failed without a VM, and so did one more.
        ([of_the_vm_before(FOUND)], False),
        ([of_the_vm_before(of_the_vm_before(FOUND))], False),
        ([_next(of_the_vm_before(FOUND))], False),
        # The one before had another disk: somebody put this one there.
        ([_next(_kept(Y))], False),
        ([_next(_kept(Y), ssh_verified_at=1.0)], True),
        # Its own creation made it.
        ([_next(_kept(Y)) | of_a_new_disk("g", "g")], True),
        # The first VM of its owner.
        ([_next()], True),
        ([], None),
        ([{"status": "failed"}], None),
    ],
)
def test_a_disk_that_was_only_found_is_the_owners_once_a_vm_ran_on_it(records, own):
    assert names_the_disk(records, X) is own
