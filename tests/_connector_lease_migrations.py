"""Migrations an old-head upgrade stage must still carry.

The forward-upgrade suites migrate a database to an old head, then run
today's code against it to build their fixtures. Today's retirement Begin,
cancel and delete revoke credential leases (and request the revoke of
provider-minted credentials, C5, connector drivers C2), so those tables must
exist at every head those suites stage. The migrations only create new tables (on
``datasources``, ``jobs`` and ``threads``, all present since cutover, or on
nothing), so applying them early changes no other object.
"""

LEASE_TABLE_MIGRATIONS = ("0346_", "0347_", "0430_", "0639_")

# Today's catalog reads select ``models.served_model_id`` (0552): a fixture
# that creates a thread resolves the default chat model through them. 0552
# adds one nullable column to ``models`` (present since cutover) and renames
# duplicated model ids, which an old-head fixture database does not have.
#
# They also filter on ``models.access`` and read the restricted-models deny
# set from ``model_access`` (0581, validated by 0582): one column with a
# constant default on ``models`` and one new table whose foreign keys point at
# ``models``, ``users`` and ``projects`` (all present since cutover).
#
# And they select ``models.color`` (0596): one nullable column without a
# default on ``models`` and nothing else.
CATALOG_COLUMN_MIGRATIONS = ("0552_", "0581_", "0582_", "0596_")

# Today's ``get_job`` selects ``jobs.harness_image`` (0559): every fixture
# that reads a job back goes through it. 0559 adds one nullable column each to
# ``agents`` and ``jobs`` (both present since cutover) and nothing else.
HARNESS_IMAGE_COLUMN_MIGRATIONS = ("0559_",)

# Today's ``get_job`` and job lists also select ``jobs.title`` (0566). 0566
# adds one nullable column to ``jobs`` (present since cutover) and nothing else.
JOB_TITLE_COLUMN_MIGRATIONS = ("0566_",)

# Today's provisioners label and attest a workspace with its job's or
# session's own network (``jobs.network_tier``, ``threads.network_tier``,
# 0586) and refuse when it can't be read. 0586 adds one nullable column each
# to ``jobs`` and ``threads`` with an unvalidated check, and re-adds the check
# of ``projects.network_tier`` (present since 0016) unvalidated.
NETWORK_COLUMN_MIGRATIONS = ("0586_",)


def is_lease_table_migration(name: str) -> bool:
    return name.startswith(
        LEASE_TABLE_MIGRATIONS
        + CATALOG_COLUMN_MIGRATIONS
        + HARNESS_IMAGE_COLUMN_MIGRATIONS
        + JOB_TITLE_COLUMN_MIGRATIONS
        + NETWORK_COLUMN_MIGRATIONS
    )
