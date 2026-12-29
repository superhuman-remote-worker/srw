"""An expert's voice resolves as it did before a job could name one.

The existing golden test of the expert roles compares the resolver with
itself, so it cannot see a change of the resolver. These cases are compared
with files written from the resolver as it was (``tests/_live_expert_golden``
says what is recorded and why): the resolved roster, its warnings, the texts
the voice engine gets and what the back office is told.
"""

from __future__ import annotations

import pytest

from tests._live_expert_golden import CASES, FIXTURES, fixture, record


def test_every_case_has_its_record_and_the_other_way_round():
    assert {path.stem for path in FIXTURES.glob("*.json")} == set(CASES)


@pytest.mark.parametrize("name", list(CASES))
def test_the_case_resolves_as_recorded(name):
    expected = fixture(name)
    actual = record(name)
    # In parts, so that a failure names what changed.
    for part in sorted(set(expected) | set(actual)):
        assert actual.get(part) == expected.get(part), part
