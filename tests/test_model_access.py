"""The restricted-models predicate and its place in the grants PDP.

``model_allowed`` is the one check behind every model decision: the PDP
(``evaluate`` / ``strip_to_grants``), the default resolver, the delivery
backstop and ``/api/models``. Design:
knowledge-base/knowledge/features/restricted_models.md (§ The rule, § Build
decisions B5/B6).
"""

from __future__ import annotations

from shared.runtime.core.capability_grants import (
    CATALOG,
    evaluate,
    resolve_grants,
    strip_to_grants,
)
from shared.runtime.core.model_access import (
    MODEL_DENIED_KEY,
    allowed_ids,
    model_allowed,
    refusal_reason,
    without_model_denied,
)


def _grants(*, selection=None, denied=()):
    grants = resolve_grants(user_rows=[], project_rows=[], global_rows=[])
    grants["model_selection"] = selection
    grants[MODEL_DENIED_KEY] = list(denied)
    return grants


class TestModelAllowed:
    def test_admin_may_use_everything(self):
        assert model_allowed("x", None)

    def test_open_model_without_a_list(self):
        assert model_allowed("a", _grants())

    def test_restricted_model_not_listed_for_the_user(self):
        assert not model_allowed("x", _grants(denied=["x"]))

    def test_the_list_still_narrows(self):
        grants = _grants(selection=["a"])
        assert model_allowed("a", grants)
        assert not model_allowed("b", grants)

    def test_neither_setting_widens_the_other(self):
        # Listed for x (not denied) but off the user's model_selection.
        assert not model_allowed("x", _grants(selection=["a"]))
        # On the list but restricted and not listed.
        assert not model_allowed("x", _grants(selection=["x"], denied=["x"]))

    def test_empty_list_allows_none(self):
        assert not model_allowed("a", _grants(selection=[]))

    def test_non_strings_are_not_judged(self):
        assert model_allowed(None, _grants(selection=[]))
        assert model_allowed("", _grants(selection=[]))

    def test_refusal_reason_names_restricted_first(self):
        grants = _grants(selection=["a"], denied=["x"])
        assert refusal_reason("a", grants) is None
        assert refusal_reason("x", grants) == (
            "model_selection: model 'x' is not available to you"
        )
        assert refusal_reason("b", grants) == (
            "model_selection: model 'b' is not in the permitted set"
        )

    def test_allowed_ids_keeps_order(self):
        assert allowed_ids(["c", "x", "a"], _grants(denied=["x"])) == ["c", "a"]

    def test_refused_models_reads_only_model_refusals(self):
        from shared.runtime.core.model_access import refused_models

        grants = _grants(selection=["a"], denied=["x"])
        texts = [refusal_reason("x", grants), refusal_reason("b", grants)]
        assert refused_models(texts) == ["x", "b"]
        assert refused_models([*texts, "shell_tools: tools.shell requires it"]) is None
        assert refused_models([]) is None

    def test_the_deny_set_never_leaves_the_server(self):
        grants = _grants(denied=["x"])
        stripped = without_model_denied(grants)
        assert MODEL_DENIED_KEY not in stripped
        assert MODEL_DENIED_KEY in grants  # the input is not mutated
        assert without_model_denied(None) is None

    def test_model_denied_is_not_a_catalog_key(self):
        assert MODEL_DENIED_KEY not in CATALOG


class TestEvaluateRefusesRestrictedChatSlots:
    def test_one_violation_per_slot_under_the_model_selection_key(self):
        fragment = {
            "llm": {"model": "x", "tactical": {"model": "a"}},
            "subagents": {
                "llm": {"model": "x"},
                "roster": {"critic": {"llm": {"model": "inherit"}}},
            },
        }
        violations = evaluate(fragment, _grants(denied=["x"]))
        # Two slots on the same model are one refusal for the reader.
        assert violations == ["model_selection: model 'x' is not available to you"]

    def test_helper_slots_are_never_refused(self):
        # B5: auxiliary and summarization fall back at dispatch instead.
        fragment = {
            "llm": {"model": "a", "summarization": {"model": "x"}},
            "auxiliary": {"model": "x"},
        }
        assert evaluate(fragment, _grants(denied=["x"])) == []

    def test_admins_short_circuit(self):
        assert (
            evaluate({"llm": {"model": "x"}}, _grants(denied=["x"]), is_admin=True)
            == []
        )


class TestStripDropsRestrictedPins:
    def test_a_restricted_pin_goes_without_a_list(self):
        # Before the rewrite, the `allowed is not None` guard kept it in place
        # while reporting it dropped.
        fragment = {
            "llm": {"model": "x"},
            "subagents": {"roster": {"critic": {"llm": {"model": "x"}}}},
        }
        stripped, dropped = strip_to_grants(fragment, _grants(denied=["x"]))
        assert stripped["llm"] == {}
        assert stripped["subagents"]["roster"]["critic"]["llm"] == {}
        assert dropped == ["model_selection"]
        assert evaluate(stripped, _grants(denied=["x"])) == []
        assert fragment["llm"] == {"model": "x"}  # never mutated in place

    def test_an_allowed_pin_stays(self):
        fragment = {"llm": {"model": "a", "tactical": {"model": "x"}}}
        stripped, dropped = strip_to_grants(fragment, _grants(selection=["a"]))
        assert stripped["llm"] == {"model": "a", "tactical": {}}
        assert dropped == ["model_selection"]
