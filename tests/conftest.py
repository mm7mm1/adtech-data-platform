from __future__ import annotations

import logging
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


@pytest.fixture(autouse=True)
def _restore_logging():
    """The CLI points the root logger at the stdout of the test that ran it; give the next test its own."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)
