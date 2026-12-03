"""The network tiers: reach order, the installation's settings, who may choose."""

from __future__ import annotations

import json

import pytest
from pydantic import BaseModel, ValidationError

from shared.network_tiers import (
    NETWORK_TIERS,
    Creator,
    InvalidNetworkSettings,
    NetworkSettings,
    NetworkTier,
    NetworkTierRefused,
    TierPolicy,
    allowed_tiers,
    caller_extra_body_allowed,
    ceiling_ok,
    check_project_network_tier,
    decide_network_tier,
    narrower_of,
    network_settings,
    public_internet,
    reach,
)

THREE = json.dumps(
    {
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
        "no-internet": {"public": False, "caller_extra_body": False},
    }
)
ALL = network_settings({"WORKSPACE_NETWORK_TIERS": THREE})
OLD_CHART = network_settings({})


class TestReachOrder:
    def test_the_three_names_in_reach_order(self):
        assert NETWORK_TIERS == ("no-internet", "internet-only", "home-allowed")
        assert [reach(tier) for tier in NETWORK_TIERS] == [0, 1, 2]

    def test_an_unknown_name_has_no_reach(self):
        with pytest.raises(ValueError):
            reach("lab")

    @pytest.mark.parametrize(
        ("a", "b", "narrower"),
        [
            ("no-internet", "home-allowed", "no-internet"),
            ("home-allowed", "internet-only", "internet-only"),
            ("internet-only", "internet-only", "internet-only"),
        ],
    )
    def test_narrower_of(self, a, b, narrower):
        assert narrower_of(a, b) == narrower
        assert narrower_of(b, a) == narrower

    def test_ceiling_ok_allows_equal_and_narrower_only(self):
        assert ceiling_ok("internet-only", "internet-only")
        assert ceiling_ok("no-internet", "internet-only")
        assert not ceiling_ok("home-allowed", "internet-only")

    def test_the_literal_type_refuses_other_names(self):
        class Body(BaseModel):
            network_tier: NetworkTier | None = None

        assert Body(network_tier="no-internet").network_tier == "no-internet"
        with pytest.raises(ValidationError) as refused:
            Body(network_tier="offline")
        assert refused.value.errors()[0]["loc"] == ("network_tier",)


class TestInstallationSettings:
    def test_unset_is_the_two_tiers_every_chart_rendered(self):
        settings = network_settings({})
        assert settings.rendered() == ("internet-only", "home-allowed")
        assert settings.default == "internet-only"
        assert not settings.renders("no-internet")
        assert settings.public_internet("internet-only")

    def test_empty_values_count_as_unset(self):
        settings = network_settings(
            {"WORKSPACE_NETWORK_TIERS": "", "WORKSPACE_NETWORK_DEFAULT": " "}
        )
        assert settings == network_settings({})

    def test_the_rendered_tiers_and_their_switches(self):
        assert ALL.rendered() == NETWORK_TIERS
        assert not ALL.public_internet("no-internet")
        assert not ALL.caller_extra_body("no-internet")
        assert ALL.public_internet("home-allowed")

    def test_caller_extra_body_follows_public_when_missing(self):
        settings = network_settings(
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {
                        "internet-only": {"public": True},
                        "no-internet": {"public": False},
                    }
                )
            }
        )
        assert settings.caller_extra_body("internet-only")
        assert not settings.caller_extra_body("no-internet")
        allowed = network_settings(
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {
                        "internet-only": {"public": True},
                        "no-internet": {"public": False, "caller_extra_body": True},
                    }
                )
            }
        )
        assert allowed.caller_extra_body("no-internet")
        assert caller_extra_body_allowed("no-internet", allowed)

    def test_an_unrendered_tier_reaches_nothing_and_takes_no_extra_body(self):
        assert not OLD_CHART.public_internet("no-internet")
        assert not OLD_CHART.caller_extra_body("no-internet")

    def test_the_default_comes_from_the_chart(self):
        settings = network_settings(
            {
                "WORKSPACE_NETWORK_TIERS": THREE,
                "WORKSPACE_NETWORK_DEFAULT": "no-internet",
            }
        )
        assert settings.default == "no-internet"

    @pytest.mark.parametrize(
        "environ",
        [
            {"WORKSPACE_NETWORK_TIERS": "not json"},
            {"WORKSPACE_NETWORK_TIERS": "[]"},
            {"WORKSPACE_NETWORK_TIERS": json.dumps({"internet-only": True})},
            {"WORKSPACE_NETWORK_TIERS": json.dumps({"internet-only": {}})},
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {"internet-only": {"public": "yes"}}
                )
            },
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {"internet-only": {"public": True, "caller_extra_body": 1}}
                )
            },
            # A default the installation renders no policy for.
            {"WORKSPACE_NETWORK_DEFAULT": "no-internet"},
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {"no-internet": {"public": False}}
                ),
            },
            {"WORKSPACE_NETWORK_DEFAULT": "offline"},
        ],
    )
    def test_values_the_chart_never_renders_are_a_configuration_error(self, environ):
        with pytest.raises(InvalidNetworkSettings):
            network_settings(environ)

    def test_a_policy_under_another_name_is_ignored(self):
        settings = network_settings(
            {
                "WORKSPACE_NETWORK_TIERS": json.dumps(
                    {"internet-only": {"public": True}, "lab": {"public": True}}
                )
            }
        )
        assert settings.rendered() == ("internet-only",)

    def test_public_internet_reads_the_environment(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
        monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
        assert public_internet("internet-only")
        assert not public_internet("no-internet")
        monkeypatch.delenv("WORKSPACE_NETWORK_TIERS")
        assert not public_internet("no-internet")

    def test_allowed_tiers(self):
        assert allowed_tiers("internet-only", ALL) == ("no-internet", "internet-only")
        assert (
            allowed_tiers("internet-only", ALL, caller_is_admin=True) == NETWORK_TIERS
        )
        assert allowed_tiers("home-allowed", OLD_CHART) == (
            "internet-only",
            "home-allowed",
        )


def _decide(**kwargs):
    kwargs.setdefault("settings", ALL)
    kwargs.setdefault("has_project", True)
    kwargs.setdefault("project_tier", None)
    kwargs.setdefault("work", "job")
    return decide_network_tier(**kwargs)


def _refused(**kwargs) -> NetworkTierRefused:
    with pytest.raises(NetworkTierRefused) as refused:
        _decide(**kwargs)
    return refused.value


class TestPersonOrApiCaller:
    """A job or session that a person or an API caller creates."""

    def test_without_a_choice_the_project_default_then_the_installation(self):
        assert _decide(project_tier="no-internet") == ("no-internet", "project")
        assert _decide(project_tier=None) == ("internet-only", "installation")
        assert _decide(has_project=False) == ("internet-only", "installation")

    @pytest.mark.parametrize("work", ["job", "session"])
    def test_anyone_may_narrow(self, work):
        choice = _decide(
            work=work, project_tier="home-allowed", requested="no-internet"
        )
        assert choice.tier == "no-internet"
        assert choice.source == work

    def test_the_same_network_as_the_default_counts_as_a_choice(self):
        assert _decide(requested="internet-only").source == "job"

    @pytest.mark.parametrize("work", ["job", "session"])
    def test_only_an_admin_may_widen(self, work):
        refused = _refused(work=work, requested="home-allowed")
        assert refused.reason == "ceiling"
        assert str(refused) == (
            f"This {work} may run on `no-internet` or `internet-only`: the "
            "project's default is `internet-only`, and only an administrator "
            "can choose a wider network."
        )
        assert _decide(work=work, requested="home-allowed", caller_is_admin=True) == (
            "home-allowed",
            work,
        )

    def test_the_ceiling_is_the_project_default_not_the_installation(self):
        refused = _refused(project_tier="no-internet", requested="internet-only")
        assert str(refused).startswith("This job may run on `no-internet`: ")

    def test_without_a_project_the_text_names_the_installation(self):
        refused = _refused(has_project=False, requested="home-allowed")
        assert "the installation's default is `internet-only`" in str(refused)

    def test_an_unrendered_tier_is_refused_even_for_an_admin(self):
        refused = _refused(
            settings=OLD_CHART, requested="no-internet", caller_is_admin=True
        )
        assert refused.reason == "unrendered"
        assert str(refused) == "This installation has no `no-internet` network policy."

    def test_an_unrendered_project_default_is_refused_not_approximated(self):
        refused = _refused(settings=OLD_CHART, project_tier="no-internet")
        assert refused.reason == "unrendered"


class TestLineage:
    """A job that a job or session started."""

    def test_the_default_is_the_narrower_of_creator_and_project(self):
        online = Creator("session", "internet-only")
        # An online session in an offline project starts offline jobs.
        assert _decide(creator=online, project_tier="no-internet") == (
            "no-internet",
            "project",
        )
        offline = Creator("job", "no-internet")
        assert _decide(creator=offline, project_tier="home-allowed") == (
            "no-internet",
            "lineage",
        )
        equal = Creator("job", "internet-only")
        assert _decide(creator=equal).source == "lineage"

    def test_an_admins_agent_is_capped_too(self):
        refused = _refused(
            creator=Creator("job", "no-internet"),
            project_tier="home-allowed",
            requested="internet-only",
            caller_is_admin=True,
        )
        assert refused.reason == "ceiling"
        assert str(refused) == (
            "This job may run on `no-internet`: the job that started it runs on "
            "`no-internet`, and work that other work starts can't have a wider "
            "network."
        )

    def test_the_project_caps_an_online_creator(self):
        refused = _refused(
            creator=Creator("session", "home-allowed"),
            project_tier="no-internet",
            requested="internet-only",
        )
        assert "the project's default is `no-internet`" in str(refused)

    def test_narrowing_below_the_ceiling_is_allowed(self):
        assert _decide(
            creator=Creator("session", "home-allowed"),
            project_tier="home-allowed",
            requested="no-internet",
        ) == ("no-internet", "job")

    def test_a_sub_job_on_its_parents_workspace_gets_exactly_its_parents(self):
        parent = Creator("job", "home-allowed")
        # Wider than the project: the pod it shares is labelled with it.
        assert _decide(
            creator=parent, same_workspace_as_creator=True, project_tier=None
        ) == ("home-allowed", "lineage")
        refused = _refused(
            creator=parent, same_workspace_as_creator=True, requested="no-internet"
        )
        assert refused.reason == "ceiling"


class TestWorkspaces:
    def test_a_vm_cannot_run_offline(self):
        refused = _refused(requested="no-internet", workspace_backend="vm")
        assert refused.reason == "vm"
        assert "`no-internet`" in str(refused)
        assert _decide(requested="internet-only", workspace_backend="vm").tier == (
            "internet-only"
        )

    def test_a_vm_in_an_offline_project_is_refused_too(self):
        assert _refused(project_tier="no-internet", workspace_backend="vm").reason == (
            "vm"
        )

    def test_a_manifest_hosted_workspace_cannot_run_offline(self):
        refused = _refused(requested="no-internet", manifest_hosted=True)
        assert refused.reason == "manifest_hosted"
        assert _decide(
            requested="home-allowed", manifest_hosted=True, caller_is_admin=True
        )

    @pytest.mark.parametrize("backend", ["sandbox", "virtual", "none", None])
    def test_other_workspaces_run_offline(self, backend):
        assert _decide(requested="no-internet", workspace_backend=backend).tier == (
            "no-internet"
        )

    def test_a_tier_an_operator_made_public_is_not_refused(self):
        settings = NetworkSettings(
            tiers={
                "no-internet": TierPolicy(public=True, caller_extra_body=True),
                "internet-only": TierPolicy(public=True, caller_extra_body=True),
            }
        )
        assert _decide(
            settings=settings, requested="no-internet", workspace_backend="vm"
        ).tier == ("no-internet")


class TestProjectDefault:
    def test_an_owner_may_clear_or_narrow(self):
        check_project_network_tier(None, caller_is_admin=False, settings=ALL)
        check_project_network_tier("no-internet", caller_is_admin=False, settings=ALL)
        check_project_network_tier("internet-only", caller_is_admin=False, settings=ALL)

    def test_an_owner_may_not_widen_past_the_installation(self):
        with pytest.raises(NetworkTierRefused) as refused:
            check_project_network_tier(
                "home-allowed", caller_is_admin=False, settings=ALL
            )
        assert str(refused.value) == (
            "This project's default may be `no-internet` or `internet-only`: the "
            "installation's default is `internet-only`, and only an administrator "
            "can choose a wider network."
        )

    def test_an_admin_may_choose_any_rendered_tier(self):
        check_project_network_tier("home-allowed", caller_is_admin=True, settings=ALL)
        with pytest.raises(NetworkTierRefused) as refused:
            check_project_network_tier(
                "no-internet", caller_is_admin=True, settings=OLD_CHART
            )
        assert refused.value.reason == "unrendered"
