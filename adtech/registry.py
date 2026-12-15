"""The account registry: which platform accounts the collectors pull.

It is a warehouse table, not code: adding or pausing an account is one
INSERT or UPDATE by an analyst, with no deploy and no code review in the way.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from adtech.warehouse import BaseWarehouse

ACCOUNTS_TABLE = "config_platform_accounts"
ACCOUNTS_SCHEMA = {
    "platform": "VARCHAR",
    "account_id": "VARCHAR",
    "account_name": "VARCHAR",
    "advertiser_id": "VARCHAR",
    "advertiser_name": "VARCHAR",
    "report_id": "VARCHAR",
    "active": "BOOLEAN",
}


@dataclass(frozen=True)
class Account:
    platform: str
    account_id: str
    account_name: str
    advertiser_id: str
    advertiser_name: str
    report_id: str | None = None


def active_accounts(wh: BaseWarehouse, platform: str) -> list[Account]:
    if not wh.table_exists(ACCOUNTS_TABLE):
        return []
    rows = wh.query(
        f"SELECT platform, account_id, account_name, advertiser_id, advertiser_name, report_id "
        f"FROM {ACCOUNTS_TABLE} WHERE platform = ? AND active ORDER BY account_id",
        [platform],
    )
    return [Account(**row) for row in rows]


def write_accounts(wh: BaseWarehouse, rows: list[dict[str, Any]], *, loaded_at: datetime) -> None:
    wh.replace_table(ACCOUNTS_TABLE, ACCOUNTS_SCHEMA, rows, loaded_at=loaded_at)
