"""Idle eligibility is a clock/hold decision, never physical release authority."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest


def setup():
    from shared.workspace_idle_policy import RuntimeIdentity, IdleEpisode

    entered = datetime(2026, 9, 20, 12, tzinfo=timezone.utc)
    runtime = RuntimeIdentity("job", str(uuid4()), "vm", str(uuid4()), str(uuid4()))
    episode = IdleEpisode(
        str(uuid4()), 7, "human_message", str(uuid4()), entered, None, 0, runtime
    )
    return entered, runtime, episode


def evaluate(episode, runtime, now, **kwargs):
    from shared.workspace_idle_policy import evaluate_idle

    values = dict(enabled=True, supported=True, human_wait_current=True)
    values.update(kwargs)
    return evaluate_idle(episode, now=now, runtime=runtime, **values)


@pytest.mark.parametrize(
    "seconds,state", [(899, "warm"), (900, "eligible"), (93600, "eligible")]
)
def test_default_human_wait_boundary(seconds, state):
    entered, runtime, episode = setup()
    decision = evaluate(episode, runtime, entered + timedelta(seconds=seconds))
    assert decision.state == state
    assert decision.due_at == entered + timedelta(seconds=900)
    assert (decision.episode_id, decision.revision) == (episode.episode_id, 7)


@pytest.mark.parametrize(
    "field", ["control_hold", "recovery_hold", "cleanup_hold", "restore_hold"]
)
def test_existing_lifecycle_hold_vetoes_elapsed_wait(field):
    entered, runtime, episode = setup()
    result = evaluate(episode, runtime, entered + timedelta(hours=26), **{field: True})
    assert result.state == "held" and result.reason == field


@pytest.mark.parametrize(
    "settings,reason",
    [
        ({"enabled": False}, "policy_disabled"),
        ({"supported": False}, "unsupported_runtime"),
        ({"human_wait_current": False}, "not_human_wait"),
    ],
)
def test_elapsed_capacity_or_unsupported_state_does_not_become_idle(settings, reason):
    entered, runtime, episode = setup()
    result = evaluate(episode, runtime, entered + timedelta(hours=26), **settings)
    assert result.state == "blocked" and result.reason == reason


def test_expiring_activity_removes_only_policy_veto_and_never_resets_clock():
    from shared.workspace_idle_policy import ActivityLeaseView

    entered, runtime, episode = setup()
    expires = entered + timedelta(hours=1)
    lease = ActivityLeaseView("execution", runtime, expires, True)
    result = evaluate(
        episode, runtime, expires - timedelta(microseconds=1), leases=(lease,)
    )
    assert result.state == "held" and result.reason == "activity_lease"
    expired = evaluate(episode, runtime, expires, leases=(lease,))
    assert expired.state == "eligible" and expired.due_at == entered + timedelta(
        seconds=900
    )
    assert episode.entered_at == entered and episode.revision == 7


def test_unknown_lease_authority_and_wrong_runtime_fail_closed():
    from shared.workspace_idle_policy import ActivityLeaseView

    entered, runtime, episode = setup()
    now = entered + timedelta(hours=1)
    for lease in (
        ActivityLeaseView("access", runtime, entered, False),
        ActivityLeaseView(
            "access", replace(runtime, runtime_uid=str(uuid4())), now, True
        ),
    ):
        assert evaluate(episode, runtime, now, leases=(lease,)).state == "blocked"


@pytest.mark.parametrize(
    "change",
    [
        "future",
        "naive",
        "bad_uid",
        "boolean_revision",
        "integer_generation",
        "wait_kind",
        "backend",
        "owner_kind",
    ],
)
def test_malformed_or_future_episode_cannot_authorize_eligibility(change):
    entered, runtime, episode = setup()
    now = entered + timedelta(minutes=20)
    if change == "future":
        episode = replace(episode, entered_at=now + timedelta(seconds=1))
    elif change == "naive":
        episode = replace(episode, entered_at=entered.replace(tzinfo=None))
    elif change == "bad_uid":
        episode = replace(
            episode, runtime_identity=replace(runtime, runtime_uid="node-name")
        )
    elif change == "boolean_revision":
        episode = replace(episode, revision=True)
    elif change == "integer_generation":
        episode = replace(
            episode, runtime_identity=replace(runtime, runtime_generation=3)
        )
    elif change == "wait_kind":
        episode = replace(episode, wait_kind=[])
    else:
        episode = replace(episode, runtime_identity=replace(runtime, **{change: []}))
    assert evaluate(episode, runtime, now).state == "blocked"


def test_explicit_never_and_extension_override_preserve_original_entry():
    entered, runtime, episode = setup()
    now = entered + timedelta(hours=3)
    assert evaluate(episode, runtime, now, warm_seconds=None).reason == "never_suspend"
    extended = replace(
        episode, override_until=now + timedelta(seconds=1), extend_count=1
    )
    assert evaluate(extended, runtime, now).state == "warm"
    assert extended.entered_at == entered


def transition(prior, event, runtime, now, **kwargs):
    from shared.workspace_idle_policy import transition_idle_episode

    values = dict(
        revision=prior.revision if prior else 0,
        expected_episode_id=prior.episode_id if prior else None,
    )
    values.update(kwargs)
    return transition_idle_episode(
        prior, event=event, runtime=runtime, now=now, **values
    )


def test_duplicate_wait_preserves_id_time_and_revision():
    entered, runtime, episode = setup()
    result = transition(
        episode,
        "enter",
        runtime,
        entered + timedelta(minutes=2),
        wait_kind=episode.wait_kind,
        wait_key=episode.wait_key,
    )
    assert result.episode == episode and result.revision == 7


def test_different_question_and_exit_reentry_advance_fence():
    entered, runtime, episode = setup()
    question = str(uuid4())
    result = transition(
        episode,
        "enter",
        runtime,
        entered + timedelta(minutes=2),
        wait_kind="human_approval",
        wait_key=question,
    )
    assert result.episode.episode_id != episode.episode_id
    assert result.episode.entered_at == entered + timedelta(minutes=2)
    assert result.revision == 8
    ended = transition(result.episode, "exit", runtime, entered + timedelta(minutes=3))
    assert ended.episode is None and ended.revision == 9
    restarted = transition(
        None,
        "enter",
        runtime,
        entered + timedelta(minutes=4),
        revision=9,
        wait_kind="human_message",
        wait_key=str(uuid4()),
    )
    assert restarted.revision == 10


def test_access_only_wake_rebind_preserves_question_age_and_extensions():
    entered, runtime, episode = setup()
    episode = replace(
        episode, override_until=entered + timedelta(hours=1), extend_count=2
    )
    successor = replace(
        runtime, runtime_uid=str(uuid4()), runtime_generation=str(uuid4())
    )
    result = transition(episode, "rebind", successor, entered + timedelta(minutes=30))
    assert result.episode.runtime_identity == successor and result.revision == 8
    assert result.episode.episode_id == episode.episode_id
    assert result.episode.entered_at == entered
    assert (
        result.episode.override_until == episode.override_until
        and result.episode.extend_count == 2
    )
    assert (
        evaluate(episode, successor, entered + timedelta(hours=2)).reason
        == "runtime_changed"
    )


def test_presence_event_is_noop_and_cannot_reset_extension_cap():
    entered, runtime, episode = setup()
    episode = replace(
        episode, extend_count=4, override_until=entered + timedelta(hours=1)
    )
    result = transition(episode, "presence", runtime, entered + timedelta(hours=2))
    assert result.episode == episode and result.revision == 7


def test_extend_rearms_effective_interval_without_changing_entry_and_caps_clicks():
    from shared.workspace_idle_policy import IdlePolicyError

    entered, runtime, episode = setup()
    for count in range(1, 5):
        now = entered + timedelta(minutes=10 * count)
        result = transition(
            episode, "extend", runtime, now, warm_seconds=900, extension_cap=4
        )
        episode = result.episode
        assert episode.entered_at == entered
        assert episode.override_until == now + timedelta(seconds=900)
        assert episode.extend_count == count
    with pytest.raises(IdlePolicyError, match="extension_limit"):
        transition(episode, "extend", runtime, now, warm_seconds=900, extension_cap=4)


def test_stale_reply_or_revision_cannot_close_new_episode():
    from shared.workspace_idle_policy import IdlePolicyError

    entered, runtime, episode = setup()
    for kwargs in ({"expected_episode_id": str(uuid4())}, {"revision": 6}):
        with pytest.raises(IdlePolicyError, match="episode_changed"):
            transition(
                episode, "exit", runtime, entered + timedelta(minutes=1), **kwargs
            )


def test_episode_serialization_excludes_revision_and_roundtrips_exact_identity():
    from shared.workspace_idle_policy import episode_document, read_episode

    entered, runtime, episode = setup()
    document = episode_document(episode)
    assert "revision" not in document and document["version"] == 1
    assert document["entered_at"] == "2026-09-20T12:00:00+00:00"
    assert read_episode(document, revision=7) == episode


@pytest.mark.parametrize("event,kind", [([], "human_message"), ("enter", {})])
def test_malformed_transition_tags_have_bounded_failure(event, kind):
    from shared.workspace_idle_policy import IdlePolicyError

    entered, runtime, episode = setup()
    with pytest.raises(IdlePolicyError, match="invalid_idle_event"):
        transition(
            episode, event, runtime, entered, wait_kind=kind, wait_key=str(uuid4())
        )


def test_malformed_lease_kind_is_blocked():
    from shared.workspace_idle_policy import ActivityLeaseView

    entered, runtime, episode = setup()
    lease = ActivityLeaseView([], runtime, entered + timedelta(hours=1), True)
    assert (
        evaluate(episode, runtime, entered + timedelta(hours=1), leases=(lease,)).state
        == "blocked"
    )


@pytest.mark.parametrize("count,override", [(4, False), (0, True)])
def test_partial_extension_state_cannot_erase_or_invent_a_hold(count, override):
    from shared.workspace_idle_policy import (
        episode_document,
        read_episode,
        IdlePolicyError,
    )

    entered, runtime, episode = setup()
    changed = replace(
        episode,
        extend_count=count,
        override_until=entered + timedelta(hours=2) if override else None,
    )
    assert evaluate(changed, runtime, entered + timedelta(hours=1)).state == "blocked"
    document = episode_document(episode)
    document.update(
        extend_count=count,
        override_until=(entered + timedelta(hours=2)).isoformat() if override else None,
    )
    with pytest.raises(IdlePolicyError):
        read_episode(document, revision=7)


# --- last access, unfinished completion work, a dependent job ---------------

ENTERED, RUNTIME, EPISODE = setup()
ANOTHER_POD = replace(RUNTIME, runtime_uid=str(uuid4()))
#: The new arguments of ``evaluate_idle`` with their defaults written out.
DEFAULTS = {
    "last_access_at": None,
    "completion_hold": False,
    "talk_hold": False,
    "dependent_hold": False,
}


def after(**elapsed):
    return ENTERED + timedelta(**elapsed)


def lease(kind="access", runtime=RUNTIME, expires_at=None, proven_live=True):
    from shared.workspace_idle_policy import ActivityLeaseView

    return ActivityLeaseView(kind, runtime, expires_at or after(hours=30), proven_live)


def test_last_access_moves_the_due_time():
    accessed = after(seconds=600)

    def answer(now, episode=EPISODE, last_access_at=accessed, **kwargs):
        decision = evaluate(
            episode, RUNTIME, now, last_access_at=last_access_at, **kwargs
        )
        return decision.state, decision.reason, decision.due_at

    due = accessed + timedelta(seconds=900)
    assert answer(due - timedelta(microseconds=1)) == ("warm", "human_wait_warm", due)
    assert answer(due) == ("eligible", "human_wait_elapsed", due)
    # Only ever later: an access from before the wait does not shorten it, and
    # an extension that lasts longer than the wait after the access stays.
    first_due = after(seconds=900)
    assert answer(first_due, last_access_at=after(seconds=-600)) == (
        "eligible",
        "human_wait_elapsed",
        first_due,
    )
    extended = replace(EPISODE, override_until=after(hours=2), extend_count=1)
    assert answer(due, episode=extended) == (
        "warm",
        "human_wait_warm",
        after(hours=2),
    )
    # The expiry of an open connection lies ahead, which is no wrong time.
    assert answer(due, last_access_at=due)[0] == "warm"
    assert answer(due, warm_seconds=None) == ("held", "never_suspend", None)
    assert answer(due, last_access_at=accessed.replace(tzinfo=None))[:2] == (
        "blocked",
        "invalid_idle_time",
    )


def test_completion_and_dependent_holds():
    late = after(hours=26)

    def answer(**kwargs):
        decision = evaluate(EPISODE, RUNTIME, late, **kwargs)
        return decision.state, decision.reason

    # Each hold in the order it is named; the ones after it hold as well.
    order = [
        "control_hold",
        "recovery_hold",
        "cleanup_hold",
        "restore_hold",
        "completion_hold",
        "talk_hold",
        "dependent_hold",
    ]
    for position, hold in enumerate(order):
        assert answer(**{hold: True}) == ("held", hold)
        assert answer(
            **dict.fromkeys(order[position:], True),
            leases=(lease(),),
            warm_seconds=None,
        ) == ("held", hold)
    assert answer(leases=(lease(),)) == ("held", "activity_lease")
    assert answer() == ("eligible", "human_wait_elapsed")
    # A Job that does not wait, or runs elsewhere, is refused for that first.
    assert answer(completion_hold=True, human_wait_current=False) == (
        "blocked",
        "not_human_wait",
    )
    for hold in ("completion_hold", "talk_hold", "dependent_hold"):
        assert answer(**{hold: 1}) == ("blocked", "invalid_idle_state")


#: Every case of the tests above as one call, with the answer it had before the
#: new arguments: name -> (episode, now, arguments, (state, reason)).
BEFORE = {
    "young": (EPISODE, after(seconds=899), {}, ("warm", "human_wait_warm")),
    "due": (EPISODE, after(seconds=900), {}, ("eligible", "human_wait_elapsed")),
    "a day old": (EPISODE, after(hours=26), {}, ("eligible", "human_wait_elapsed")),
    **{
        hold: (EPISODE, after(hours=26), {hold: True}, ("held", hold))
        for hold in ("control_hold", "recovery_hold", "cleanup_hold", "restore_hold")
    },
    "switched off": (
        EPISODE,
        after(hours=26),
        {"enabled": False},
        ("blocked", "policy_disabled"),
    ),
    "unsupported": (
        EPISODE,
        after(hours=26),
        {"supported": False},
        ("blocked", "unsupported_runtime"),
    ),
    "wait is over": (
        EPISODE,
        after(hours=26),
        {"human_wait_current": False},
        ("blocked", "not_human_wait"),
    ),
    "no episode": (None, after(hours=26), {}, ("blocked", "not_human_wait")),
    "live lease": (
        EPISODE,
        after(hours=1),
        {"leases": (lease("execution"),)},
        ("held", "activity_lease"),
    ),
    "expired lease": (
        EPISODE,
        after(hours=1),
        {"leases": (lease("execution", expires_at=after(hours=1)),)},
        ("eligible", "human_wait_elapsed"),
    ),
    "unproven lease": (
        EPISODE,
        after(hours=1),
        {"leases": (lease(proven_live=False),)},
        ("blocked", "activity_authority_unproven"),
    ),
    "lease of another Pod": (
        EPISODE,
        after(hours=1),
        {"leases": (lease(runtime=ANOTHER_POD),)},
        ("blocked", "activity_runtime_changed"),
    ),
    "lease without a kind": (
        EPISODE,
        after(hours=1),
        {"leases": (lease([]),)},
        ("blocked", "invalid_activity_lease"),
    ),
    "from the future": (
        replace(EPISODE, entered_at=after(hours=2)),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_time"),
    ),
    "naive": (
        replace(EPISODE, entered_at=ENTERED.replace(tzinfo=None)),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_time"),
    ),
    "boolean revision": (
        replace(EPISODE, revision=True),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_state"),
    ),
    "wait kind": (
        replace(EPISODE, wait_kind=[]),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_state"),
    ),
    **{
        f"identity {field}": (
            replace(EPISODE, runtime_identity=replace(RUNTIME, **{field: value})),
            after(hours=1),
            {},
            ("blocked", "invalid_idle_identity"),
        )
        for field, value in (
            ("runtime_uid", "node-name"),
            ("runtime_generation", 3),
            ("backend", []),
            ("owner_kind", []),
        )
    },
    "another Pod": (
        replace(EPISODE, runtime_identity=ANOTHER_POD),
        after(hours=2),
        {},
        ("blocked", "runtime_changed"),
    ),
    "never": (
        EPISODE,
        after(hours=3),
        {"warm_seconds": None},
        ("held", "never_suspend"),
    ),
    "extended": (
        replace(EPISODE, override_until=after(hours=4), extend_count=1),
        after(hours=3),
        {},
        ("warm", "human_wait_warm"),
    ),
    "extended without an end": (
        replace(EPISODE, extend_count=4),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_state"),
    ),
    "an end without extension": (
        replace(EPISODE, override_until=after(hours=2)),
        after(hours=1),
        {},
        ("blocked", "invalid_idle_state"),
    ),
}


@pytest.mark.parametrize("case", BEFORE)
def test_defaults_answer_as_before(case):
    episode, now, arguments, before = BEFORE[case]
    left_out = evaluate(episode, RUNTIME, now, **arguments)
    assert (left_out.state, left_out.reason) == before
    assert evaluate(episode, RUNTIME, now, **arguments, **DEFAULTS) == left_out
