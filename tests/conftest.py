from __future__ import annotations

from datetime import datetime

import pytest

from adtech.registry import write_accounts
from adtech.sources.synthetic import World
from adtech.warehouse import Warehouse


@pytest.fixture
def wh():
    warehouse = Warehouse()
    yield warehouse
    warehouse.close()


@pytest.fixture(scope="session")
def world():
    return World(seed=11, n_advertisers=3)


@pytest.fixture
def registry(wh, world):
    write_accounts(wh, world.registry_rows(), loaded_at=datetime(2026, 9, 1))
