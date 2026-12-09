from datetime import date, timedelta

from adtech.sources.synthetic import World


def test_same_seed_builds_the_same_world():
    a, b = World(seed=3), World(seed=3)
    assert [(c.campaign_id, c.name) for c in a.campaigns] == [(c.campaign_id, c.name) for c in b.campaigns]
    assert a.delivery(a.campaigns[0], a.campaigns[0].start) == b.delivery(b.campaigns[0], b.campaigns[0].start)


def test_another_seed_builds_another_world():
    assert [c.campaign_id for c in World(seed=3).campaigns] != [c.campaign_id for c in World(seed=4).campaigns]


def test_recent_days_are_restated_upward_until_final(world):
    campaign = next(c for c in world.campaigns if c.plan_line and c.plan_line.objective == "AlwaysOn")
    day = date(2026, 10, 7)
    costs = [world.reported(campaign, day, day + timedelta(days=age)).cost_usd for age in (1, 2, 3, 10)]
    assert costs[0] < costs[1] < costs[2] == costs[3] == world.delivery(campaign, day).cost_usd


def test_today_is_never_reported(world):
    campaign = world.campaigns[0]
    assert world.reported(campaign, campaign.start, campaign.start) is None


def test_campaigns_of_a_plan_line_carry_its_id_in_the_name(world):
    for campaign in world.campaigns:
        if campaign.plan_line:
            assert campaign.plan_line.plan_line_id in campaign.name


def test_weekend_spend_converts_at_fridays_fixing(world):
    saturday, friday = date(2026, 10, 10), date(2026, 10, 9)
    assert world.fx_fixing("EUR", saturday) is None
    assert world.spend_rate("EUR", saturday) == world.fx_fixing("EUR", friday)
