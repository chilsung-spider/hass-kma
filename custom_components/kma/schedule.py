"""서비스별 호출 시각 계산.

모든 호출은 매시 50분(+ 설치마다 고정된 0~3분)에 맞춘다. 초단기실황은 정시 약
40분 뒤, 초단기예보는 약 45분 뒤에 게시되고, 단기예보 발표시각(02, 05, ... 23시)
보다는 항상 15분 이상 늦다.
"""

from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any

from .const import (
    ALL_SERVICES,
    CONF_DAILY_LIMIT,
    CONF_SCAN_INTERVAL,
    CONF_SERVICES,
    DEFAULT_DAILY_LIMIT,
    DEFAULT_SCAN_INTERVAL,
    DEFAULT_SERVICE_INTERVAL,
    DEFAULT_SERVICES,
    MAX_DAILY_LIMIT,
    MAX_SCAN_INTERVAL,
    MIN_DAILY_LIMIT,
    MIN_SCAN_INTERVAL,
    SERVICE_INTERVALS,
)
from .helpers import KST

HOUR = 3600
MAX_OFFSET_SECONDS = 180

# 05:50 기준이면 3시간 주기는 02:50, 05:50, ...(단기예보 발표 50분 뒤),
# 6시간 주기는 05:50, 11:50, 17:50, 23:50(육상예보 발표 50분 뒤)이 된다.
_ANCHOR = datetime.datetime(2000, 1, 1, 5, 50, tzinfo=KST).timestamp()


def enabled_services(options: Mapping[str, Any]) -> list[str]:
    """옵션에서 켠 서비스 목록. 저장된 선택이 없으면 기본값을 쓴다."""
    selected = options.get(CONF_SERVICES)
    if selected is None:
        selected = DEFAULT_SERVICES
    return [service for service in ALL_SERVICES if service in selected]


def scan_interval(options: Mapping[str, Any]) -> int:
    """허용 범위로 제한한 최소 간격(분)."""
    value = int(options.get(CONF_SCAN_INTERVAL, DEFAULT_SCAN_INTERVAL))
    return min(MAX_SCAN_INTERVAL, max(MIN_SCAN_INTERVAL, value))


def daily_limit(options: Mapping[str, Any]) -> int:
    """허용 범위로 제한한 하루 호출 한도."""
    value = int(options.get(CONF_DAILY_LIMIT, DEFAULT_DAILY_LIMIT))
    return min(MAX_DAILY_LIMIT, max(MIN_DAILY_LIMIT, value))


class ServiceSchedule:
    """서비스별 호출 슬롯. 시각은 모두 epoch 초다."""

    def __init__(self, interval_minutes: int, offset_seconds: int) -> None:
        self._floor = interval_minutes
        self._anchor = _ANCHOR + offset_seconds

    def period(self, service: str) -> int:
        """호출 간격(초). 매시 50분을 지키도록 시간 단위로 올림한다."""
        minutes = max(
            self._floor, SERVICE_INTERVALS.get(service, DEFAULT_SERVICE_INTERVAL)
        )
        return -(-minutes // 60) * HOUR

    def current_slot(self, service: str, now: float) -> float:
        """now 이전(같은 시각 포함)의 가장 최근 슬롯."""
        period = self.period(service)
        return self._anchor + (now - self._anchor) // period * period

    def next_slot(self, service: str, now: float) -> float:
        """now 이후의 첫 슬롯."""
        return self.current_slot(service, now) + self.period(service)
