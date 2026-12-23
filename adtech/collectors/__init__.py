"""One collector per source; in production each was its own function on its own schedule."""

from __future__ import annotations

import time
from collections.abc import Callable

from adtech.collectors.base import AccountCollector, Collector, RunSummary
from adtech.collectors.cm360 import Cm360Collector
from adtech.collectors.dv360 import Dv360Collector
from adtech.collectors.fx import FxCollector
from adtech.collectors.google_ads import GoogleAdsCollector
from adtech.collectors.media_plan import MediaPlanCollector
from adtech.collectors.meta import MetaCollector
from adtech.collectors.tiktok import TikTokCollector
from adtech.warehouse import BaseWarehouse

__all__ = ["AccountCollector", "Collector", "FxCollector", "RunSummary", "build_collectors"]


def build_collectors(wh: BaseWarehouse, platforms, *, sleep: Callable[[float], None] = time.sleep) -> list[Collector]:
    return [
        MediaPlanCollector(wh, platforms.sheets, sleep=sleep),
        FxCollector(wh, platforms.fx, sleep=sleep),
        GoogleAdsCollector(wh, platforms.google_ads, sleep=sleep),
        MetaCollector(wh, platforms.meta, sleep=sleep),
        TikTokCollector(wh, platforms.tiktok, sleep=sleep),
        Dv360Collector(wh, platforms.dv360, sleep=sleep),
        Cm360Collector(wh, platforms.cm360, sleep=sleep),
    ]
