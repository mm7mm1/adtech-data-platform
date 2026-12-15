"""Each failure scenario must hold every check behind its guarantee (adtech/scenarios.py)."""

import pytest

from adtech.scenarios import SCENARIOS


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.__name__)
def test_scenario_holds_its_guarantee(scenario):
    result = scenario()
    failed = [what for what, ok in result.checks if not ok]
    assert result.checks and not failed, f"{result.title}: {failed}"
