"""DataUpdateCoordinator for KMA integration."""

from __future__ import annotations

import asyncio
import datetime
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from homeassistant.config_entries import ConfigEntry, ConfigSubentry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.util import dt as dt_util

from .api import (
    AwsObservation,
    KmaActivationRequiredError,
    KmaApiClient,
    KmaApiError,
    KmaConnectionError,
    KmaRequestBlockedError,
    KmaTransientError,
    UltraFcst,
    UltraNcst,
    VillageForecast,
    request_scope,
)
from .const import (
    API_STATUS_AWS_KEYS,
    AWS_ATTEMPT_INTERVAL_MINUTES,
    AWS_FUTURE_TOLERANCE_MINUTES,
    AWS_MAX_OBSERVATION_AGE_MINUTES,
    AWS_POLL_INTERVAL_SECONDS,
    CONF_AWS_STATION_ID,
    DOMAIN,
    LAND_ZONE_TO_AREA_NO,
    LAND_ZONE_TO_OFFICE_STN,
    LAND_ZONE_TO_PM10_STN,
    NCST_MAX_AGE_HOURS,
    PROVINCE_WARNING_KEYWORDS,
    SERVICE_AWS,
)
from .guard import NOT_APPLIED, RequestGuard
from .helpers import (
    KST,
    aws_station_key,
    now_kst,
    parse_pcp,
    parse_sno,
    redact_auth_key,
)
from .schedule import ServiceSchedule, enabled_services, scan_interval

_LOGGER = logging.getLogger(__name__)

# 허브 진단에 노출하는 AWS 실패 요약. URL/요청 파라미터/토큰/관측값을 담지 않는다.
# 관측소 자체의 data["status"]/last_error 는 상세(redacted)하게 유지한다.
_AWS_HUB_ERROR_SUMMARY = "error: AWS 관측 자료 조회 실패"

# 502/503/504를 받은 서비스를 한 번만 다시 부르기까지 기다리는 시간(초).
RETRY_DELAY = 5 * 60
# 같은 서비스를 다시 부르기까지의 최소 시간(초). 수동 갱신에도 적용한다.
MIN_CALL_GAP = 10 * 60
# 호출이 없어도 이 간격으로 상태를 다시 계산해, 오래된 실황이 현재값으로 남지 않게 한다.
TICK_SECONDS = 10 * 60


@dataclass(frozen=True)
class CurrentWeather:
    """현재 날씨(실황 우선, 없으면 단기예보 폴백)를 표현하는 통합 값."""

    tmp: float | None  # 기온 (℃)
    reh: float | None  # 습도 (%)
    wsd: float | None  # 풍속 (m/s)
    vec: float | None  # 풍향 (deg)
    pty: str | None  # 강수형태
    sky: str | None  # 하늘상태
    pcp: float | None  # 1시간 강수량 (mm)
    sno: float | None  # 1시간 신적설 (cm, 예보값 — 실황엔 없음)
    pop: float | None  # 강수확률 (%, 예보값)
    source: str  # "ncst"(실황) | "village"(단기예보) | "none"
    observed_at: datetime.datetime | None = None  # 실황 관측시각 (KST aware)


@dataclass(frozen=True)
class ForecastPoint:
    """시간별 예보 1포인트 (초단기예보 6시간 + 단기예보 병합)."""

    dt: datetime.datetime  # 예보 시각 (KST naive)
    tmp: float | None
    sky: str | None
    pty: str | None
    reh: float | None
    wsd: float | None
    vec: float | None
    pop: float | None  # 강수확률 (%)
    pcp: float | None  # 1시간 강수량 (mm)
    sno: float | None  # 1시간 신적설 (cm)


class _ApiStatusMixin:
    """API별 활용신청 상태/누적 에러 카운트를 추적하는 공통 로직.

    binary_sensor.KmaApiStatusBinarySensor / sensor.KmaApiErrorCountSensor가
    이 믹스인의 api_status/api_error_counts/api_last_error_times를 그대로 읽으므로,
    이 로직을 쓰는 코디네이터는 어떤 종류든 자동으로 활용신청 상태/에러 카운트
    진단 센서 대상이 될 수 있다(binary_sensor.py/sensor.py의 API_STATUS_*_KEYS
    목록에 key를 추가하기만 하면 됨).
    """

    def _init_api_status(self, keys: Iterable[str]) -> None:
        self._api_error_counts: dict[str, int] = {k: 0 for k in keys}
        self._api_last_error_time: dict[str, datetime.datetime | None] = {
            k: None for k in self._api_error_counts
        }

    def _count_error(self, api_key: str) -> None:
        self._api_error_counts[api_key] = self._api_error_counts.get(api_key, 0) + 1
        self._api_last_error_time[api_key] = datetime.datetime.now(
            datetime.timezone.utc
        )

    @property
    def api_status(self) -> dict[str, str]:
        """현재 기록된 API별 접근 상태."""
        return (self.data or {}).get("api_status", {})

    @property
    def api_error_counts(self) -> dict[str, int]:
        """API별 누적 에러 카운트 (세션 기준)."""
        return dict(self._api_error_counts)

    @property
    def api_last_error_times(self) -> dict[str, datetime.datetime | None]:
        """API별 마지막 에러 발생 시각 (UTC aware). 에러 없으면 None."""
        return dict(self._api_last_error_time)


@dataclass(frozen=True)
class _Service:
    """서비스 하나를 부르는 방법과 결과를 담는 방법."""

    label: str
    data_key: str
    fetch: Callable[[], Awaitable[Any]]
    # 정상 응답이 비어 있을 때 이전 값을 유지할지. 비시즌이나 발표 없음처럼 빈 값이
    # 정상인 자료는 False로 두어, 끝난 정보가 남지 않게 한다.
    keep_when_empty: bool = True
    empty: Any = None
    # (새 값, 이전 값)으로 실제 저장할 값을 만든다.
    merge: Callable[[Any, Any], Any] | None = None


def _is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, list) and not value)


class _ServiceCoordinator(_ApiStatusMixin, DataUpdateCoordinator[dict[str, Any]]):
    """켜진 서비스를 각자의 주기에 맞춰 부르는 공통 코디네이터.

    갱신은 10분마다 돌지만 그때 부를 차례가 된 서비스만 요청한다. 나머지는 이전
    값을 그대로 둔다. 실제 허용 여부는 RequestGuard가 정한다.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: ConfigEntry,
        guard: RequestGuard | None,
        *,
        name: str,
        prefix: str,
        services: dict[str, _Service],
        signature: str = "",
    ) -> None:
        enabled = enabled_services(config_entry.options)
        self._services = {key: services[key] for key in enabled if key in services}
        self._guard = guard
        self._prefix = prefix
        self._schedule = ServiceSchedule(
            scan_interval(config_entry.options), guard.offset if guard else 0
        )
        self._init_api_status(self._services)
        self._retry_at: dict[str, float] = {}
        self._stale: set[str] = set()
        self._received_at: dict[str, float] = {}
        self._manual: set[str] = set()
        self._probe: str | None = None
        # 겹친 갱신이 서로의 결과를 이전 값으로 덮어쓰지 않게 한다.
        self._update_lock = asyncio.Lock()
        super().__init__(
            hass,
            _LOGGER,
            config_entry=config_entry,
            name=name,
            update_interval=timedelta(seconds=TICK_SECONDS),
        )
        if guard is not None:
            guard.bind(prefix, signature)
            self.data = self._restore()

    def _target(self, service: str) -> str:
        return f"{self._prefix}:{service}"

    def _restore(self) -> dict[str, Any]:
        """재시작 전에 받은 자료와 상태로 시작한다."""
        data: dict[str, Any] = {}
        status: dict[str, str] = {}
        for service, spec in self._services.items():
            target = self._target(service)
            if (last := self._guard.recall_status(target)) is not None:
                status[service] = last
                if last != "ok":
                    self._stale.add(service)
            if (stored := self._guard.recall_value(target)) is not None:
                data[spec.data_key], self._received_at[service] = stored
        data["api_status"] = status
        return data

    # -- 부를 차례 ------------------------------------------------------------

    def _is_due(self, service: str, now: float) -> bool:
        # 차단이 풀리기 전에 지나간 호출은 한꺼번에 채우지 않고 다음 슬롯을 기다린다.
        resumed_at = self._guard.resumed_at or 0
        if resumed_at < self._retry_at.get(service, 0) <= now:
            return True
        slot = self._schedule.current_slot(service, now)
        if slot <= resumed_at:
            return False
        last = self._guard.last_call(self._target(service))
        return last is None or last < slot - MIN_CALL_GAP

    def _next_due(self, service: str, now: float) -> float:
        if self._is_due(service, now):
            return now
        slot = self._schedule.next_slot(service, now)
        last = self._guard.last_call(self._target(service))
        if last is not None and last >= slot - MIN_CALL_GAP:
            slot += self._schedule.period(service)
        return min(slot, self._retry_at.get(service, slot))

    def next_call_at(self) -> float | None:
        """다음 정기 호출 시각. 부를 서비스가 없으면 None."""
        now = dt_util.utcnow().timestamp()
        return min(
            (
                self._next_due(service, now)
                for service in self._services
                if not self._guard.is_refused(service)
            ),
            default=None,
        )

    @callback
    def _schedule_refresh(self) -> None:
        """다음 슬롯, 재시도, 10분 경계 중 가장 이른 때에 갱신한다."""
        now = dt_util.utcnow().timestamp()
        ticks = [(now // TICK_SECONDS + 1) * TICK_SECONDS]
        ticks += [self._schedule.next_slot(service, now) for service in self._services]
        ticks += [at for at in self._retry_at.values() if at > now]
        # HA가 초 아래를 버리고 예약하므로, 정해진 시각보다 이르지 않게 1초를 더한다.
        self.update_interval = timedelta(seconds=min(ticks) - now + 1)
        super()._schedule_refresh()

    @property
    def services(self) -> list[str]:
        """이 코디네이터가 부르는 서비스."""
        return list(self._services)

    @callback
    def mark_manual_refresh(self, services: Iterable[str] | None = None) -> None:
        """다음 갱신에서 차례가 아니어도 부르게 한다(10분에 한 번까지)."""
        wanted = self._services if services is None else services
        self._manual.update(service for service in wanted if service in self._services)

    async def async_probe(self, service: str) -> None:
        """연결 복구를 확인하도록 이 서비스만 한 번 부른다."""
        self._probe = service
        await self.async_refresh()

    # -- 갱신 ----------------------------------------------------------------

    async def _async_update_data(self) -> dict[str, Any]:
        """차례가 된 서비스만 부른다. 실패한 서비스는 이전 값을 유지한다."""
        async with self._update_lock:
            return await self._async_call_due_services()

    async def _async_call_due_services(self) -> dict[str, Any]:
        now = dt_util.utcnow().timestamp()
        probe, self._probe = self._probe, None
        data = dict(self.data or {})
        status = dict(data.get("api_status", {}))
        if probe is not None:
            await self._call(probe, data, status, probe=True)
        else:
            manual, self._manual = self._manual, set()
            await asyncio.gather(
                *(
                    self._call(service, data, status)
                    for service in self._services
                    if self._is_due(service, now)
                    or (service in manual and self._gap_passed(service, now))
                )
            )
        data["api_status"] = status
        return data

    def _gap_passed(self, service: str, now: float) -> bool:
        last = self._guard.last_call(self._target(service))
        return last is None or now - last >= MIN_CALL_GAP

    async def _call(
        self,
        service: str,
        data: dict[str, Any],
        status: dict[str, str],
        *,
        probe: bool = False,
    ) -> None:
        """서비스 하나를 부르고 결과를 data와 status에 반영한다."""
        spec = self._services[service]
        target = self._target(service)
        if not probe and (reason := self._guard.refusal(service)) is not None:
            _LOGGER.debug("%s 호출을 건너뜁니다: %s", spec.label, reason)
            self._stale.add(service)
            return
        retrying = self._retry_at.pop(service, None) is not None
        result: Any = None
        try:
            with request_scope(service, target, probe=probe):
                result = await spec.fetch()
        except KmaRequestBlockedError as err:
            _LOGGER.debug("%s 호출을 건너뜁니다: %s", spec.label, err.reason)
            self._stale.add(service)
            return
        except KmaActivationRequiredError:
            _LOGGER.warning(
                "%s API 미신청(403). 활용신청이 필요합니다. 24시간 동안 부르지 않습니다.",
                spec.label,
            )
            outcome = NOT_APPLIED
        except KmaConnectionError as err:
            # 서비스마다 경고하지 않는다. 연결이 끊기면 RequestGuard가 한 번 알린다.
            _LOGGER.debug("%s 연결 실패: %s", spec.label, err)
            outcome = f"error: {err}"
        except KmaTransientError as err:
            _LOGGER.warning("%s 일시 오류: %s", spec.label, err)
            outcome = f"error: {err}"
            if not retrying:
                self._retry_at[service] = dt_util.utcnow().timestamp() + RETRY_DELAY
        except KmaApiError as err:
            _LOGGER.warning("%s 업데이트 경고: %s", spec.label, err)
            outcome = f"error: {err}"
        except Exception:
            # 한 서비스의 해석 오류로 함께 받은 다른 자료까지 버리지 않는다.
            _LOGGER.exception("%s 응답을 처리하지 못했습니다.", spec.label)
            outcome = "error: 응답 처리 실패"
        else:
            outcome = "ok"

        status[service] = outcome
        self._guard.remember(target, outcome)
        if outcome.startswith("error"):
            self._count_error(service)
        self._apply(service, outcome, result, data)

    def _apply(
        self, service: str, outcome: str, result: Any, data: dict[str, Any]
    ) -> None:
        spec = self._services[service]
        previous = data.get(spec.data_key)
        empty = _is_empty(result)
        if outcome.startswith("error") or (empty and spec.keep_when_empty):
            if outcome != "ok" or not _is_empty(previous):
                self._stale.add(service)
            data.setdefault(spec.data_key, spec.empty)
            return
        if empty:
            value = spec.empty
        elif spec.merge is not None:
            value = spec.merge(result, previous)
        else:
            value = result
        data[spec.data_key] = value
        self._stale.discard(service)
        self._received_at[service] = dt_util.utcnow().timestamp()
        self._guard.remember_value(self._target(service), value)

    @property
    def api_status(self) -> dict[str, str]:
        """API별 접근 상태. 403 대기 중인 서비스는 어느 지역에서든 not_applied다."""
        status = dict(super().api_status)
        for service in self._services:
            if self._guard.is_refused(service):
                status[service] = NOT_APPLIED
        return status


class KmaForecastCoordinator(_ServiceCoordinator):
    """KMA 예·특보 데이터 코디네이터 (Zone 서브엔트리 단위)."""

    def __init__(
        self,
        hass: HomeAssistant,
        client: KmaApiClient,
        config_entry: ConfigEntry,
        subentry: ConfigSubentry,
        guard: RequestGuard,
    ) -> None:
        """코디네이터 초기화."""
        self.client = client
        self.subentry = subentry
        self.nx = subentry.data["nx"]
        self.ny = subentry.data["ny"]
        self.land_reg = subentry.data["land_reg"]
        self.marine_reg = subentry.data["marine_reg"]
        self.stn = LAND_ZONE_TO_PM10_STN.get(
            self.land_reg, 108
        )  # PM10/적설/미세먼지 시간통계 관측지점(기본값 서울)
        self.area_no = LAND_ZONE_TO_AREA_NO.get(
            self.land_reg, "1100000000"
        )  # 생활/보건기상지수 지역코드
        self.office_stn = LAND_ZONE_TO_OFFICE_STN.get(
            self.land_reg, 109
        )  # 지방기상청 관서코드(기본값 서울)
        self.lat = subentry.data["latitude"]
        self.lon = subentry.data["longitude"]

        super().__init__(
            hass,
            config_entry,
            guard,
            name=f"{DOMAIN}_{subentry.subentry_id}",
            prefix=subentry.subentry_id,
            services=self._service_table(),
            # Zone을 다른 위치로 재구성하면 이전 위치의 자료를 쓰지 않는다.
            signature=f"{self.nx},{self.ny},{self.land_reg},{self.marine_reg}",
        )

    def _service_table(self) -> dict[str, _Service]:
        client = self.client
        return {
            "ncst": _Service(
                "초단기실황",
                "ncst",
                lambda: client.async_get_ultra_ncst(self.nx, self.ny),
            ),
            "ultra": _Service(
                "초단기예보",
                "ultra",
                lambda: client.async_get_ultra_fcst(self.nx, self.ny),
                empty=[],
            ),
            "village_forecast": _Service(
                "동네예보",
                "village",
                self._fetch_village,
                empty=[],
                merge=self._merge_village,
            ),
            "land_forecast": _Service(
                "육상예보",
                "land",
                lambda: client.async_get_land_forecast(self.land_reg),
                empty=[],
            ),
            "marine_forecast": _Service(
                "해상예보",
                "marine",
                lambda: client.async_get_marine_forecast(self.marine_reg),
                empty=[],
            ),
            "warning_now": _Service(
                "기상특보",
                "warnings",
                lambda: client.async_get_warning_now(),
                keep_when_empty=False,
                empty=[],
                merge=self._filter_warnings,
            ),
            "pm10": _Service(
                "미세먼지(PM10)",
                "pm10",
                lambda: client.async_get_pm10_now(stn=self.stn),
            ),
            "uv_index": _Service(
                "자외선지수",
                "uv_index",
                lambda: client.async_get_uv_index(area_no=self.area_no),
            ),
            "air_stagnation": _Service(
                "대기정체지수",
                "air_stagnation",
                lambda: client.async_get_air_stagnation_index(area_no=self.area_no),
            ),
            # 꽃가루는 계절 서비스라 비시즌에는 빈 응답이 정상이다.
            "oak_pollen": _Service(
                "꽃가루(참나무)",
                "oak_pollen",
                lambda: client.async_get_oak_pollen_risk(area_no=self.area_no),
                keep_when_empty=False,
            ),
            "pine_pollen": _Service(
                "꽃가루(소나무)",
                "pine_pollen",
                lambda: client.async_get_pine_pollen_risk(area_no=self.area_no),
                keep_when_empty=False,
            ),
            "weed_pollen": _Service(
                "꽃가루(잡초류)",
                "weed_pollen",
                lambda: client.async_get_weed_pollen_risk(area_no=self.area_no),
                keep_when_empty=False,
            ),
            "radar_precipitation": _Service(
                "레이더 강수강도",
                "radar_precipitation",
                lambda: client.async_get_radar_precipitation(dong_code=self.area_no),
            ),
            "sfc_observation": _Service(
                "고해상도 지상관측",
                "sfc_observation",
                lambda: client.async_get_sfc_observation(lat=self.lat, lon=self.lon),
            ),
            # 비시즌에는 위험구역이 없어 빈 값이 정상이다.
            "heat_wave_risk": _Service(
                "영향예보(폭염)",
                "heat_wave_risk",
                lambda: client.async_get_heat_wave_risk(stn=self.office_stn),
                keep_when_empty=False,
            ),
            "cold_wave_risk": _Service(
                "영향예보(한파)",
                "cold_wave_risk",
                lambda: client.async_get_cold_wave_risk(stn=self.office_stn),
                keep_when_empty=False,
            ),
            # 최근 24시간 내 발표분이 없으면 빈 값이 정상이다.
            "hazard_info": _Service(
                "기상정보",
                "hazard_info",
                lambda: client.async_get_hazard_info(stn=self.office_stn),
                keep_when_empty=False,
            ),
            "weather_commentary": _Service(
                "날씨해설",
                "weather_commentary",
                lambda: client.async_get_weather_commentary(stn=self.office_stn),
                keep_when_empty=False,
            ),
            "snow_depth": _Service(
                "적설관측",
                "snow_depth",
                lambda: client.async_get_snow_depth(stn=self.stn),
            ),
            "pm10_hourly": _Service(
                "미세먼지 시간통계",
                "pm10_hourly",
                lambda: client.async_get_pm10_hourly_stats(stn=self.stn),
            ),
        }

    async def _fetch_village(self) -> list[VillageForecast]:
        """동네예보. 최신 발표분이 비어 있을 때만 직전 발표분을 한 번 더 조회한다."""
        latest, earlier = self._iter_forecast_base_times(now_kst(), count=2)
        forecasts = await self._get_village(*latest)
        if forecasts:
            return forecasts
        try:
            return await self._get_village(*earlier)
        except KmaRequestBlockedError:
            return []

    async def _get_village(self, base_date: str, base_time: str) -> list:
        return await self.client.async_get_village_forecast(
            self.nx, self.ny, base_date=base_date, base_time=base_time
        )

    @staticmethod
    def _merge_village(
        new: list[VillageForecast], previous: list[VillageForecast] | None
    ) -> list[VillageForecast]:
        """새 발표분은 다음 시각부터 시작하므로, 그 전까지는 이전 발표분을 남긴다."""
        first = min(f"{v.fcst_date}{v.fcst_time}" for v in new)
        current_hour = now_kst().strftime("%Y%m%d%H00")
        kept = [
            v
            for v in previous or []
            if current_hour <= f"{v.fcst_date}{v.fcst_time}" < first
        ]
        return kept + new

    def _filter_warnings(
        self, new: list[dict[str, Any]], _previous: list[dict[str, Any]] | None
    ) -> list[dict[str, Any]]:
        """전국 특보에서 이 지역의 특보만 남긴다."""
        keywords = PROVINCE_WARNING_KEYWORDS.get(self.land_reg, [])
        return [
            w
            for w in new
            if any(
                kw in w.get("REG_UP_KO", "") or kw in w.get("REG_KO", "")
                for kw in keywords
            )
        ]

    @property
    def refresh_meta(self) -> dict[str, bool]:
        """마지막으로 새 자료를 받지 못해 이전 값을 유지한 데이터 항목 여부."""
        return {
            f"{spec.data_key}_stale": service in self._stale
            for service, spec in self._services.items()
        }

    @property
    def current_village(self) -> VillageForecast | None:
        """현재 시각(KST 정시)의 동네예보 레코드. 없으면 None."""
        current_hour = now_kst().strftime("%Y%m%d%H00")
        for vf in (self.data or {}).get("village") or []:
            if f"{vf.fcst_date}{vf.fcst_time}" == current_hour:
                return vf
        return None

    @property
    def has_upcoming_village(self) -> bool:
        """현재 시각 이후의 동네예보가 하나라도 있는지."""
        current_hour = now_kst().strftime("%Y%m%d%H00")
        return any(
            f"{vf.fcst_date}{vf.fcst_time}" >= current_hour
            for vf in (self.data or {}).get("village") or []
        )

    def _current_ultra(self) -> UltraFcst | None:
        """현재 시각의 초단기예보. 아직 시작 전이면 첫 시각, 모두 지났으면 None."""
        current_hour = now_kst().strftime("%Y%m%d%H00")
        for uf in (self.data or {}).get("ultra") or []:
            if f"{uf.fcst_date}{uf.fcst_time}" >= current_hour:
                return uf
        return None

    def _current_ncst(self) -> tuple[UltraNcst, datetime.datetime] | None:
        """현재값으로 쓸 수 있는 실황과 관측시각. 3시간이 지났으면 None."""
        ncst = (self.data or {}).get("ncst")
        if ncst is None:
            return None
        try:
            observed_at = datetime.datetime.strptime(
                f"{ncst.base_date}{ncst.base_time}", "%Y%m%d%H%M"
            )  # noqa: DTZ007
        except ValueError:
            return None
        if now_kst() - observed_at > timedelta(hours=NCST_MAX_AGE_HOURS):
            return None
        return ncst, observed_at.replace(tzinfo=KST)

    def get_current(self) -> CurrentWeather:
        """현재 날씨를 실황(getUltraSrtNcst) 우선으로 반환.

        실황에 없는 하늘상태(SKY)는 초단기예보(getUltraSrtFcst)로 보완하고,
        강수확률(POP)은 단기예보에서 가져온다. 실황이 없거나 3시간이 지났으면 현재
        시각의 단기예보를 쓰고, 그것도 없으면 source가 "none"이다.
        """
        vf = self.current_village
        # 적설(SNO)과 강수확률(POP)은 실황에 없으므로 단기예보에서 가져온다.
        sno = parse_sno(vf.sno) if vf else None
        pop = vf.pop if vf else None

        if (current := self._current_ncst()) is not None:
            ncst, observed_at = current
            uf = self._current_ultra()
            if uf is not None:
                sky = uf.sky
            else:
                sky = vf.sky if vf else None
            return CurrentWeather(
                tmp=ncst.t1h,
                reh=ncst.reh,
                wsd=ncst.wsd,
                vec=ncst.vec,
                pty=ncst.pty if ncst.pty is not None else (uf.pty if uf else None),
                sky=sky,
                pcp=ncst.rn1,
                sno=sno,
                pop=pop,
                source="ncst",
                observed_at=observed_at,
            )
        if vf is not None:
            return CurrentWeather(
                tmp=vf.tmp,
                reh=vf.reh,
                wsd=vf.wsd,
                vec=vf.vec,
                pty=vf.pty,
                sky=vf.sky,
                pcp=parse_pcp(vf.pcp),
                sno=sno,
                pop=pop,
                source="village",
            )
        return CurrentWeather(
            None, None, None, None, None, None, None, None, None, "none"
        )

    def forecast_points(self) -> list[ForecastPoint]:
        """시간별 예보를 초단기예보(앞 6시간) + 단기예보로 병합해 시간순 반환.

        근시간은 더 정확한 초단기예보로 덮고, 그 이후는 단기예보로 채운다.
        강수확률(POP)은 초단기예보에 없으므로 같은 시각의 단기예보에서 보완.
        """
        data = self.data or {}
        ultra = data.get("ultra") or []
        village = data.get("village") or []
        vmap = {f"{v.fcst_date}{v.fcst_time}": v for v in village}

        points: list[ForecastPoint] = []
        seen: set[str] = set()

        for u in ultra:
            key = f"{u.fcst_date}{u.fcst_time}"
            try:
                dt = datetime.datetime.strptime(key, "%Y%m%d%H%M")  # noqa: DTZ007
            except ValueError:
                continue
            seen.add(key)
            v = vmap.get(key)
            points.append(
                ForecastPoint(
                    dt=dt,
                    tmp=u.t1h,
                    sky=u.sky,
                    pty=u.pty,
                    reh=u.reh,
                    wsd=u.wsd,
                    vec=u.vec,
                    pop=(v.pop if v else None),
                    pcp=parse_pcp(u.rn1),
                    sno=(parse_sno(v.sno) if v else None),
                )
            )

        last_ultra_key = max(seen) if seen else ""
        for v in village:
            key = f"{v.fcst_date}{v.fcst_time}"
            if key <= last_ultra_key:
                continue
            try:
                dt = datetime.datetime.strptime(key, "%Y%m%d%H%M")  # noqa: DTZ007
            except ValueError:
                continue
            points.append(
                ForecastPoint(
                    dt=dt,
                    tmp=v.tmp,
                    sky=v.sky,
                    pty=v.pty,
                    reh=v.reh,
                    wsd=v.wsd,
                    vec=v.vec,
                    pop=v.pop,
                    pcp=parse_pcp(v.pcp),
                    sno=parse_sno(v.sno),
                )
            )

        # 갱신이 멈춰 있어도 이미 지난 시각의 예보를 앞으로의 예보로 내놓지 않는다.
        current_hour = now_kst().replace(minute=0, second=0, microsecond=0)
        points = [point for point in points if point.dt >= current_hour]
        points.sort(key=lambda p: p.dt)
        return points

    def next_precipitation(self) -> ForecastPoint | None:
        """앞으로 강수가 시작되는 가장 가까운 예보 포인트. 없으면 None."""
        for p in self.forecast_points():
            if p.pty and p.pty != "0":
                return p
        return None

    def _iter_forecast_base_times(
        self, now: datetime.datetime, count: int
    ) -> list[tuple[str, str]]:
        """최근 발표시각부터 과거로 count개의 (base_date, base_time) 후보를 반환.

        가장 최근 발표분이 아직 게시되지 않았을 때 이전 발표시각으로
        backoff 재시도하기 위한 후보 목록.
        """
        candidates: list[tuple[str, str]] = []
        cursor = now
        for _ in range(count):
            base_date, base_time = self._get_latest_forecast_time(cursor)
            candidates.append((base_date, base_time))
            # 직전 발표시각으로 커서 이동(해당 발표시각 16분 전)
            dt = datetime.datetime.strptime(base_date + base_time, "%Y%m%d%H%M")  # noqa: DTZ007
            cursor = dt - datetime.timedelta(minutes=16)
        return candidates

    def _get_latest_forecast_time(self, now: datetime.datetime) -> tuple[str, str]:
        """기상청 단기예보의 가장 최신 발표 시각을 계산하여 (base_date, base_time)으로 반환."""
        # 예보는 발표 시간 15분 후에 정식 제공되므로 15분 차감하여 계산
        check_time = now - datetime.timedelta(minutes=15)
        hour = check_time.hour

        forecast_hours = [2, 5, 8, 11, 14, 17, 20, 23]
        target_hour = 23
        target_date = check_time

        for h in reversed(forecast_hours):
            if hour >= h:
                target_hour = h
                break
        else:
            target_hour = 23
            target_date = check_time - datetime.timedelta(days=1)

        base_date = target_date.strftime("%Y%m%d")
        base_time = f"{target_hour:02d}00"
        return base_date, base_time


class KmaAwsCoordinator(DataUpdateCoordinator[dict[str, Any]]):
    """AWS(관측소 1분 자료) 코디네이터 — `aws_station` 서브엔트리 하나가 소유한다.

    예보/Zone 코디네이터와 완전히 분리되어, AWS의 실패/정체가 예보 갱신 결과를
    깨지 않는다. 자동 폴링 주기는 예보 scan_interval
    (60~720분)을 상속하지 않고 `AWS_POLL_INTERVAL_SECONDS`(301초) 고정이며(여유의
    근거는 const.py 주석 참고), 실제 네트워크 시도는 성공·실패·수동 갱신을 모두
    포함해 300초에 한 번을 넘기지 않는다(마지막 "시도" 기준 — 마지막 "성공"
    시각과는 별도로 추적).

    상태는 data의 `status`로만 다루며 기존 API_STATUS_* 목록에는 넣지 않는다
    (AWS 미설정 Zone에 항상 꺼진 활용신청/에러 진단 엔티티가 생기지 않도록).
    일시 오류에서도 마지막 관측 스냅샷을 유지한다(Zone 예보와 같은 방식). 신선도는
    가용성이 아니라 `aws_observation_fresh`/관측 시각으로 노출한다.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        client: KmaApiClient,
        config_entry: ConfigEntry,
        subentry: ConfigSubentry,
        guard: RequestGuard | None = None,
    ) -> None:
        """AWS 코디네이터 초기화. 호출 전에 aws_station_id가 검증되어 있어야 한다."""
        self.client = client
        self._guard = guard
        self._probe = False
        self.subentry = subentry
        self.aws_station_id = int(subentry.data[CONF_AWS_STATION_ID])
        # 부모 엔트리 ID + 지점번호 기반의 안정 식별 키(서브엔트리 ID와 무관).
        # 삭제/재추가해도 같은 지점이면 디바이스/엔티티 정체성이 재사용된다.
        self.aws_unique_key = aws_station_key(
            config_entry.entry_id, self.aws_station_id
        )
        self._target = f"{SERVICE_AWS}:{self.aws_station_id}"
        # 재시작해도 5분 간격을 지키도록 저장된 마지막 호출 시각에서 이어 간다.
        last_call = guard.last_call(self._target) if guard is not None else None
        self._last_attempt: datetime.datetime | None = (
            dt_util.utc_from_timestamp(last_call) if last_call is not None else None
        )
        # 실제 시도 결과를 보고할 허브 코디네이터(셋업에서 주입). 없으면 집계 생략.
        self.hub_coordinator: KmaHubCoordinator | KmaAwsStatusCoordinator | None = None
        # 언로드/비활성화 표시 — 진행 중이던 HTTP가 늦게 끝나도 스냅샷을
        # 되살리지 않도록 한다.
        self._shutdown = False
        super().__init__(
            hass,
            _LOGGER,
            config_entry=config_entry,
            name=f"{DOMAIN}_{self.aws_unique_key}",
            update_interval=timedelta(seconds=AWS_POLL_INTERVAL_SECONDS),
        )
        if guard is not None and (last := guard.recall_status(self._target)):
            self.data = {"status": last}

    async def async_probe(self, _service: str) -> None:
        """연결 복구를 확인하도록 간격과 관계없이 한 번 부른다."""
        self._probe = True
        await self.async_refresh()

    async def async_shutdown(self) -> None:
        """언로드/비활성화 시 폴링을 정리하고 허브 집계에서 제거한다.

        HA가 `config_entry.async_on_unload(self.async_shutdown)`을 자동 등록하므로
        엔트리 언로드·재구성(설정 해제 포함) 시 이 경로를 항상 지난다.
        """
        # 진행 중인 _async_update_data 가 이후에 완료되어도 스냅샷을 갱신하지
        # 않도록 먼저 표시한다.
        self._shutdown = True
        if self.hub_coordinator is not None:
            # 관측소 제거/언로드 시 허브 집계에서 제거해 고스트 상태를 남기지 않는다.
            self.hub_coordinator.forget_aws_station(self.aws_station_id)
        await super().async_shutdown()

    def _now(self) -> datetime.datetime:
        """UTC aware 현재 시각. 스로틀/신선도 판정의 단일 시각 소스(테스트에서 대체 가능)."""
        return datetime.datetime.now(datetime.timezone.utc)

    @property
    def aws_observation(self) -> AwsObservation | None:
        """마지막으로 수용된 AWS 관측 스냅샷. 없으면 None."""
        return (self.data or {}).get("observation")

    @property
    def aws_status(self) -> str:
        """최근 실제 시도의 결과(ok/not_applied/error: …/unknown)."""
        return (self.data or {}).get("status", "unknown")

    @property
    def aws_observation_fresh(self) -> bool:
        """관측 나이 age 가 [-5분, +15분) 이면 True.

        평가 시점의 시각으로 매번 다시 계산하므로, API가 계속 실패하더라도
        시간이 지나면 자동으로 False가 된다(센서는 마지막 값을 유지하고 관측 시각으로 신선도를 표시한다).
        상한은 엄격히 미만 — 관측시각+15분 정각부터는 오래된 값으로 본다.
        """
        obs = self.aws_observation
        if obs is None:
            return False
        age = self._now() - obs.observed_at.astimezone(datetime.timezone.utc)
        return (
            -timedelta(minutes=AWS_FUTURE_TOLERANCE_MINUTES)
            <= age
            < timedelta(minutes=AWS_MAX_OBSERVATION_AGE_MINUTES)
        )

    async def _async_update_data(self) -> dict[str, Any]:
        """AWS 최신 관측을 조회한다. 실패해도 예외를 밖으로 전파하지 않는다."""
        now = self._now()
        base: dict[str, Any] = dict(self.data or {})
        base["station_id"] = self.aws_station_id
        base.setdefault("observation", None)
        base.setdefault("status", "unknown")
        base.setdefault("last_attempt", None)
        base.setdefault("last_success", None)
        base.setdefault("error_count", 0)
        base.setdefault("last_error", None)
        base.setdefault("last_error_time", None)

        # 5분 스로틀: 마지막 네트워크 시도(성공/실패/수동 갱신 포함)로부터
        # 5분이 지나지 않았으면 호출하지 않고 이전 데이터를 그대로 둔다.
        probe, self._probe = self._probe, False
        last_attempt = self._last_attempt
        if (
            not probe
            and last_attempt is not None
            and now - last_attempt < timedelta(minutes=AWS_ATTEMPT_INTERVAL_MINUTES)
        ):
            _LOGGER.debug(
                "AWS 코디네이터 %s 스로틀 적용 — 네트워크 시도를 건너뜁니다.",
                self.aws_station_id,
            )
            return base

        # 차단, 하루 한도, 403 대기 중이면 시도하지 않는다(시도로 세지도 않는다).
        if self._guard is not None and not probe:
            reason = self._guard.refusal(SERVICE_AWS)
            if reason is not None:
                if reason == NOT_APPLIED:
                    base["status"] = NOT_APPLIED
                return base

        self._last_attempt = now

        try:
            with request_scope(SERVICE_AWS, self._target, probe=probe):
                observation = await self.client.async_get_aws_observation(
                    stn=self.aws_station_id
                )
            base["last_attempt"] = now
            # 셧다운 이후 도착한 응답은 스냅샷을 갱신하지 않는다.
            if self._shutdown:
                return base
            # 관측시각 없는 잘못된 성공 페이로드는 스냅샷에 넣지 않는다 — 저장 전에
            # 오류로 떨궈 _async_update_data 가 절대 예외를 밖으로 내보내지 않게 한다.
            if not hasattr(observation, "observed_at"):
                raise KmaApiError("AWS 관측 자료에 관측시각(observed_at)이 없습니다.")
            # 성공 처리도 try 안에서 수행한다 — _async_update_data 는 어떤 경우에도
            # 예외를 밖으로 내보내지 않는다(셋업/예보 갱신을 깨면 안 되기 때문).
            base["status"] = "ok"
            base["last_success"] = now
            previous = base.get("observation")
            if previous is not None and observation.observed_at < previous.observed_at:
                # 이전에 수용한 시각보다 과거인 자료는 새 데이터를 덮어쓰지 않는다.
                _LOGGER.debug(
                    "AWS 관측 자료 %s가 이미 수용한 %s보다 과거라 무시합니다.",
                    observation.tm,
                    previous.tm,
                )
            else:
                # 스냅샷 통째 교체 — 결측 필드를 예전 스냅샷에서 채우지 않는다.
                base["observation"] = observation
        except KmaRequestBlockedError:
            self._last_attempt = last_attempt
            return base
        except KmaActivationRequiredError as err:
            message = redact_auth_key(str(err))
            base["last_attempt"] = now
            base["status"] = "not_applied"
            base["error_count"] += 1
            base["last_error"] = message
            base["last_error_time"] = now
            _LOGGER.warning(
                "AWS 관측 자료 API 미신청(403) — 이전 관측값을 유지합니다. "
                "활용신청이 필요합니다: %s",
                message,
            )
        except Exception as err:
            # AWS의 어떤 실패도 예외로 새지 않게 막는다(예보 코디네이터와 무관하게,
            # 셋업도 AWS 때문에 깨지면 안 된다).
            message = redact_auth_key(str(err))
            base["last_attempt"] = now
            base["status"] = f"error: {message}"
            base["error_count"] += 1
            base["last_error"] = message
            base["last_error_time"] = now
            # 연결 실패는 RequestGuard가 차단할 때 한 번만 경고한다.
            _LOGGER.log(
                logging.DEBUG
                if isinstance(err, KmaConnectionError)
                else logging.WARNING,
                "AWS 관측 자료 갱신 실패 — 이전 관측값을 유지합니다: %s",
                message,
            )
        if self._guard is not None:
            self._guard.remember(self._target, base["status"])
        # 실제 시도 결과만 허브 집계에 보고한다(스로틀 캐시·셧다운 후
        # 도착한 응답은 위에서 조기 반환되어 여기 오지 않는다). 허브에는 URL/요청
        # 파라미터/토큰/관측값 없는 짧은 요약만 넘기고, 관측소 자체 상태
        # (base["status"]/last_error)는 상세(redacted)하게 유지한다.
        if not self._shutdown and self.hub_coordinator is not None:
            hub_status = (
                _AWS_HUB_ERROR_SUMMARY
                if base["status"].startswith("error")
                else base["status"]
            )
            self.hub_coordinator.record_aws_attempt(self.aws_station_id, hub_status)
        return base


class KmaImageCoordinator(_ServiceCoordinator):
    """레이더/위성/강수예측 이미지 코디네이터 (허브 단위, Zone과 무관한 전국 이미지 세트).

    ImageEntity는 `image_last_updated`를 코디네이터 갱신 시점에만 바꿔야 하므로
    (async_image 내부에서 바꾸면 순환 트리거가 됨), 바이트 페칭은 여기서 수행하고
    엔티티는 캐시된 바이트만 반환한다.

    이미지들 모두 게시 지연이 있어(레이더/강수예측 ~20분, 위성 거의 없음) 아직
    게시되지 않은 경우 async_get_*_image()가 None을 반환한다 — 이때는 이전 값을
    유지한다(에러는 아니므로 상태는 "ok"로 기록).
    """

    def __init__(
        self,
        hass: HomeAssistant,
        client: KmaApiClient,
        config_entry: ConfigEntry,
        guard: RequestGuard,
    ) -> None:
        self.client = client
        super().__init__(
            hass,
            config_entry,
            guard,
            name=f"{DOMAIN}_image",
            prefix="image",
            services={
                "radar": _Service(
                    "레이더 이미지", "radar", lambda: client.async_get_radar_image()
                ),
                "satellite": _Service(
                    "위성 이미지",
                    "satellite",
                    lambda: client.async_get_satellite_image(),
                ),
                "precipitation_forecast": _Service(
                    "강수예측 이미지",
                    "precipitation_forecast",
                    lambda: client.async_get_precipitation_forecast_image(),
                ),
                "satellite_visible": _Service(
                    "위성 가시광선 이미지",
                    "satellite_visible",
                    lambda: client.async_get_satellite_image(obs="vi006"),
                ),
                "satellite_shortwave_ir": _Service(
                    "위성 단파적외 이미지",
                    "satellite_shortwave_ir",
                    lambda: client.async_get_satellite_image(obs="sw038"),
                ),
                "satellite_water_vapor": _Service(
                    "위성 수증기 이미지",
                    "satellite_water_vapor",
                    lambda: client.async_get_satellite_image(obs="wv069"),
                ),
                "dust_satellite": _Service(
                    "황사위성영상",
                    "dust_satellite",
                    lambda: client.async_get_dust_satellite_image(),
                ),
            },
        )

    def received_at(self, service: str) -> datetime.datetime | None:
        """이미지를 받은 시각. 재시작 뒤 되살린 이미지는 원래 받은 시각이다."""
        received = self._received_at.get(service)
        return dt_util.utc_from_timestamp(received) if received is not None else None


class _AwsStatusMixin(_ApiStatusMixin):
    """AWS 관측소별 시도 결과를 모아 허브 진단 센서로 노출한다."""

    def _init_aws_status(self) -> None:
        # AWS 관측소별 "실제 시도" 결과(지점번호 -> ok/not_applied/error: …).
        # 허브가 모든 관측소를 최악값으로 집계해 기존 진단 센서로 노출한다.
        self._aws_station_status: dict[int, str] = {}
        for key in API_STATUS_AWS_KEYS:
            self._api_error_counts[key] = 0
            self._api_last_error_time[key] = None

    @property
    def api_status(self) -> dict[str, str]:
        """지진/태풍 상태 + 설정된 AWS 관측소의 집계 상태(최악값).

        AWS 관측소가 하나도 없으면(설정 전/마지막 관측소 제거) 'aws' 키를 넣지
        않는다 — 사용하지 않는 API를 'ok'로 표시하지 않기 위함이다.
        """
        status = dict(super().api_status)
        if self._aws_station_status:
            status["aws"] = self._aggregate_aws_status()
        return status

    def seed_aws_station(self, station: int, status: str) -> None:
        """재시작 전의 마지막 결과로 시작한다. 새 시도가 아니므로 세지 않는다."""
        self._aws_station_status[station] = (
            _AWS_HUB_ERROR_SUMMARY if status.startswith("error") else status
        )

    def record_aws_attempt(self, station: int, status: str) -> None:
        """AWS 관측소의 '실제 API 시도' 결과를 집계에 반영한다.

        캐시(스로틀) 갱신은 이 메서드를 부르지 않는다. 실패는 관측소별로
        남고 집계는 최악값이라, 한 관측소의 성공이 다른 관측소의 실패를 지우지 않는다.
        """
        self._aws_station_status[station] = status
        if status.startswith("error"):
            self._count_error("aws")
        self.async_update_listeners()

    def forget_aws_station(self, station: int) -> None:
        """관측소 제거/언로드 시 집계에서 제거한다(고스트 상태 방지)."""
        if self._aws_station_status.pop(station, None) is not None:
            self.async_update_listeners()

    def _aggregate_aws_status(self) -> str:
        statuses = list(self._aws_station_status.values())
        for status in statuses:
            if status.startswith("error"):
                return status
        if "not_applied" in statuses:
            return "not_applied"
        return "ok"


class KmaHubCoordinator(_AwsStatusMixin, _ServiceCoordinator):
    """지진/태풍 코디네이터 (허브 단위, Zone과 무관한 전국 데이터).

    이미지가 아니라 구조화된 데이터라 KmaImageCoordinator와는 별도로 둔다.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        client: KmaApiClient,
        config_entry: ConfigEntry,
        guard: RequestGuard | None = None,
    ) -> None:
        self.client = client
        super().__init__(
            hass,
            config_entry,
            guard,
            name=f"{DOMAIN}_hub",
            prefix="hub",
            services={
                "earthquake": _Service(
                    "지진정보",
                    "earthquake",
                    lambda: client.async_get_earthquake_recent(),
                ),
                # 활성 태풍이 없으면 빈 응답이 정상이다.
                "typhoon": _Service(
                    "태풍정보",
                    "typhoon",
                    lambda: client.async_get_typhoon_now(),
                    keep_when_empty=False,
                ),
            },
        )
        self._init_aws_status()


class KmaAwsStatusCoordinator(_AwsStatusMixin, DataUpdateCoordinator[dict[str, Any]]):
    """지진/태풍을 모두 껐을 때 AWS 진단 센서만 맡는다. 스스로 요청하지 않는다."""

    def __init__(self, hass: HomeAssistant, config_entry: ConfigEntry) -> None:
        self._init_api_status([])
        self._init_aws_status()
        super().__init__(
            hass, _LOGGER, config_entry=config_entry, name=f"{DOMAIN}_aws_status"
        )
        self.data = {}

    async def _async_update_data(self) -> dict[str, Any]:
        return self.data
