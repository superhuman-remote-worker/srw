"""Whose disk it is, as far as the VM records of its owner say."""

from __future__ import annotations

import pytest

from orchestrator.services.vm_rootdisk_use import (
    ROOTDISK_FOUND_KEY,
    last_used_disk,
    names_the_disk,
    of_its_maker,
    of_the_vm_before,
    ran_on,
    was_only_found,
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


def _next(*before, made_by=None, **more):
    """The record of the VM after these. ``made_by``: what the controller says of its
    disk."""
    vm = {
        "provision_generation": "g",
        "rootdisk_pvc_uid": X,
        ROOTDISK_FOUND_KEY: None,
        **NOT_YET,
        **of_the_vm_before(*before),
        **more,
    }
    return vm | of_its_maker(vm, X, made_by)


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
        ([_next(_kept(Y), made_by="g")], True),
        # Another one did, or nobody.
        ([_next(_kept(X), made_by="f")], True),
        ([_next(_kept(X, rootdisk_pvc_uid=None), made_by="f")], True),
        ([_next(_kept(Y), made_by="f")], False),
        ([_next(made_by="unmarked")], False),
        ([_next(made_by="unmarked", ssh_verified_at=1.0)], True),
        ([_next(_next(made_by="unmarked"))], False),
        ([_next(_next(made_by="unmarked", ssh_verified_at=1.0))], True),
        # A durable creation knows its disk itself.
        ([_next(made_by="unmarked", creation_request_id="r")], True),
        # The first VM of its owner.
        ([_next()], True),
        ([], None),
        ([{"status": "failed"}], None),
    ],
)
def test_a_disk_that_was_only_found_is_the_owners_once_a_vm_ran_on_it(records, own):
    assert names_the_disk(records, X) is own


@pytest.mark.parametrize(
    ("record", "found"),
    [
        (FOUND, True),
        (_kept(X), False),
        (_next(made_by="unmarked"), True),
        (_next(made_by="unmarked", ssh_verified_at=1.0), False),
        (_next(_kept(Y), made_by="f"), True),
        (_next(_next(made_by="unmarked")), True),
        (_next(made_by="g"), False),
        # Nobody has said yet who made it.
        (_next(_kept(Y)), False),
        ({}, False),
    ],
)
def test_what_a_cancel_leaves(record, found):
    assert was_only_found(record) is found


def test_the_record_of_an_older_version_is_not_marked():
    """It does not say which disks there were before."""
    vm = {"provision_generation": "g", "rootdisk_pvc_uid": X, **NOT_YET}
    assert of_its_maker(vm, X, "unmarked") == {}


def _durable(disk, put_on):
    """The record of a durable creation. It says nothing of the VM before."""
    return NOT_YET | {
        "rootdisk_pvc_uid": disk,
        "creation_preflight": {"expected_pvc_uid": put_on},
    }


@pytest.mark.parametrize(
    ("before", "disk"),
    [
        (_kept(X), X),
        # The last VM never ran, and the one before it did.
        (_next(_kept(X)), X),
        (_next(_kept(X, **NOT_YET)), None),
        (_next(_kept(Y), made_by="g"), None),
        (_next(FOUND), None),
        (_durable(X, X), X),
        (_durable(X, None), None),
        (_kept(None), None),
        (None, None),
    ],
)
def test_the_disk_that_the_job_worked_on_before(before, disk):
    vm = NOT_YET | {"rootdisk_pvc_uid": "new"}
    expected = disk and (disk, before)

    assert last_used_disk({"vm": vm, "last_vm": before}) == expected
    replaced = {"vm": vm | {"replaced_vm": before}}
    assert last_used_disk(replaced) == expected
    # The newest one that worked counts.
    assert last_used_disk(replaced | {"last_vm": _kept("old")}) == (
        expected or ("old", _kept("old"))
    )


def test_a_vm_that_is_deleted_was_the_last_one():
    gone = _kept(X, status="deleted")
    assert last_used_disk({"vm": gone, "last_vm": _kept(Y)}) == (X, gone)
    assert last_used_disk({"vm": gone | {"status": "ready"}}) is None
    # It never ran on its own disk, and the one before it did on another.
    gone = _next(_kept(Y), made_by="g") | {"status": "deleted"}
    assert last_used_disk({"vm": gone}) == (Y, _kept(Y))


@pytest.mark.parametrize(
    ("vm", "last_vm", "ran"),
    [
        (_next(), None, False),
        (_next(ssh_verified_at=1.0), None, True),
        # The one before it was on the same disk, and ran there or did not.
        (_next(_kept(X)), None, True),
        (_next(_kept(X, **NOT_YET)), None, False),
        (_next(_kept(Y)), None, False),
        (_next(FOUND), None, False),
        # Durable creations.
        (_durable(X, None), None, False),
        (_durable(X, X), _kept(X), True),
        (_durable(X, X), _kept(X, **NOT_YET), False),
        # There was one more before these two, and nobody knows whether it ran.
        (_durable(X, X), _durable(X, X), True),
    ],
)
def test_whether_a_vm_ran_on_the_disk(vm, last_vm, ran):
    assert ran_on({"vm": vm, "last_vm": last_vm}, X) is ran
