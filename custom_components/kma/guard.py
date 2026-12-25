"""apihub 요청 보호 장치.

설정 항목마다 하나를 두고 모든 코디네이터가 함께 쓴다. KmaApiClient._do_request가
요청을 보내기 직전에 허락을 받고(async_admit) 끝나면 결과를 알린다(finish).

- 연결 실패가 3회 이어지거나 HTTP 429를 받으면 모든 요청을 멈춘다.
- 하루 호출 한도를 지키고 마지막 50회는 초단기실황에 남겨 둔다.
- 활용신청이 필요한(403) 서비스는 24시간 동안 부르지 않는다.
- 인증키가 거부되면 재인증할 때까지 모든 요청을 멈춘다.

상태는 Store에 저장하므로 재시작이나 다시 로드로 초기화되지 않는다.
"""

from __future__ import annotations

import asyncio
import datetime
import logging
import random
from collections.abc import Awaitable, Callable, Iterable
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.event import async_track_point_in_utc_time
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .api import (
    ImageBinary,
    KmaActivationRequiredError,
    KmaApiError,
    KmaConnectionError,
    KmaInvalidKeyError,
    KmaRateLimitError,
    KmaRequestBlockedError,
    KmaTransientError,
    RequestScope,
)
from .const import (
    DAILY_RESERVE,
    DOMAIN,
    SERVICE_AUTH,
    SERVICE_AWS,
    SERVICE_NCST,
    SUBENTRY_TYPE_ZONE,
)
from .helpers import KST
from .schedule import MAX_OFFSET_SECONDS, daily_limit, enabled_services
from .storage import decode, encode

_LOGGER = logging.getLogger(__name__)

STORAGE_VERSION = 1
SAVE_DELAY = 1

FAILURE_LIMIT = 3
FIRST_PROBE_DELAY = 30 * 60
LATER_PROBE_DELAY = 6 * 3600
MIDNIGHT_PROBE_FROM = datetime.time(0, 10)
MIDNIGHT_PROBE_UNTIL = datetime.time(0, 30)
# 자정 확인까지 기다리는 가장 긴 시간(0시 10분 직후에 멈춘 경우).
PROBE_MAX_WAIT = 24 * 3600 + 20 * 60
REFUSED_WAIT = 24 * 3600
# 이보다 오래된 저장 자료는 재시작 뒤에 되살리지 않는다.
RESTORE_MAX_AGE = 24 * 3600

# 다음 복구 확인 호출의 종류.
_PROBE_FIRST = 1
_PROBE_MIDNIGHT = 2
_PROBE_LATER = 3

BLOCKED = "blocked"
DAILY_LIMIT = "daily_limit"
AUTH_ERROR = "auth_error"
NOT_APPLIED = "not_applied"
DISABLED = "disabled"
CONNECTION_STATES = ["ok", BLOCKED, DAILY_LIMIT, AUTH_ERROR]

DATA_GUARDS = f"{DOMAIN}_guards"


def _now() -> float:
    return dt_util.utcnow().timestamp()


def _kst(timestamp: float) -> datetime.datetime:
    return datetime.datetime.fromtimestamp(timestamp, KST)


def _next_kst(timestamp: float, at: datetime.time) -> float:
    """timestamp 이후 처음으로 KST 시각이 at이 되는 때."""
    now = _kst(timestamp)
    target = datetime.datetime.combine(now.date(), at, tzinfo=KST)
    if target <= now:
        target += datetime.timedelta(days=1)
    return target.timestamp()


class RequestGuard:
    """설정 항목 하나의 요청 허용 여부, 호출 수, 저장 상태."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self._hass = hass
        self._entry = entry
        self._services = frozenset(enabled_services(entry.options))
        self.limit = daily_limit(entry.options)
        has_zone = any(
            subentry.subentry_type == SUBENTRY_TYPE_ZONE
            for subentry in entry.subentries.values()
        )
        # 초단기실황을 부르지 않는 구성이면 남겨 둘 이유가 없다.
        self._reserve = (
            DAILY_RESERVE if has_zone and SERVICE_NCST in self._services else 0
        )
        self._store: Store[dict[str, Any]] = Store(
            hass, STORAGE_VERSION, _store_key(entry.entry_id), atomic_writes=True
        )
        # 이미지는 커서 호출마다 다시 쓰지 않도록 따로 저장한다.
        self._image_store: Store[dict[str, Any]] = Store(
            hass, STORAGE_VERSION, _image_store_key(entry.entry_id), atomic_writes=True
        )

        self._reset_state()
        self._in_flight: set[str] = set()
        self._changed = asyncio.Event()
        self._probe_allowed = False
        self._probe_handler: Callable[[], Awaitable[None]] | None = None
        self._unsub_probe: CALLBACK_TYPE | None = None
        self._unsub_midnight: CALLBACK_TYPE | None = None
        self._listeners: list[CALLBACK_TYPE] = []
        self._stopped = False

    def _reset_state(self) -> None:
        """저장 대상 상태를 처음 설치했을 때의 값으로 둔다."""
        self.offset = random.randint(0, MAX_OFFSET_SECONDS)
        self._day = ""
        self._counts: dict[str, int] = {}
        self._failures = 0
        self._open = False
        self._probe_stage = _PROBE_FIRST
        self._next_probe: float | None = None
        self._resumed_at: float | None = None
        self._auth_error = False
        self._refused_until: dict[str, float] = {}
        self._last_success: float | None = None
        # 대상("<묶음>:<서비스>")별 마지막 호출 시각, 결과, 받은 자료.
        self._calls: dict[str, float] = {}
        self._results: dict[str, dict[str, Any]] = {}
        self._images: dict[str, dict[str, Any]] = {}
        self._signatures: dict[str, str] = {}

    # -- 저장과 복원 ---------------------------------------------------------

    async def async_load(self) -> None:
        """저장된 상태를 불러온다."""
        stored = await self._store.async_load()
        images = await self._image_store.async_load()
        now = _now()
        if stored is not None:
            try:
                self._restore(stored, images or {}, now)
            except AttributeError, KeyError, TypeError, ValueError:
                _LOGGER.warning("저장된 호출 기록을 읽을 수 없어 새로 시작합니다.")
                self._reset_state()
        self._roll_day(now)
        self._save()

    def _restore(
        self, stored: dict[str, Any], images: dict[str, Any], now: float
    ) -> None:
        self.offset = min(MAX_OFFSET_SECONDS, max(0, int(stored["offset"])))
        self._day = stored["day"]
        self._counts = dict(stored["counts"])
        self._failures = stored["failures"]
        self._open = stored["open"]
        self._probe_stage = stored["probe_stage"]
        self._auth_error = stored["auth_error"]
        # 시계가 뒤로 바뀌었으면 미래 시각이 남아 호출이 오래 멈출 수 있다.
        self._resumed_at = _past(stored["resumed_at"], now)
        self._last_success = _past(stored["last_success"], now)
        self._calls = {
            target: called
            for target, called in stored["calls"].items()
            if called <= now
        }
        self._refused_until = {
            service: min(until, now + REFUSED_WAIT)
            for service, until in stored["refused_until"].items()
        }
        self._next_probe = (
            min(stored["next_probe"], now + PROBE_MAX_WAIT) if self._open else None
        )
        self._results = dict(stored["results"])
        self._signatures = dict(stored["signatures"])
        self._images = dict(images)

    def _as_dict(self) -> dict[str, Any]:
        return {
            "offset": self.offset,
            "day": self._day,
            "counts": self._counts,
            "failures": self._failures,
            "open": self._open,
            "probe_stage": self._probe_stage,
            "next_probe": self._next_probe,
            "resumed_at": self._resumed_at,
            "auth_error": self._auth_error,
            "refused_until": self._refused_until,
            "last_success": self._last_success,
            "calls": self._calls,
            "results": self._results,
            "signatures": self._signatures,
        }

    @callback
    def _save(self) -> None:
        if not self._stopped:
            self._store.async_delay_save(self._as_dict, SAVE_DELAY)

    async def async_save_now(self) -> None:
        """대기 중인 변경까지 곧바로 저장한다."""
        await self._store.async_save(self._as_dict())
        if self._images:
            await self._image_store.async_save(self._images)

    # -- 수명 주기 -----------------------------------------------------------

    @callback
    def async_start(self, probe_handler: Callable[[], Awaitable[None]]) -> None:
        """복구 확인과 자정 초기화 타이머를 시작한다."""
        self._probe_handler = probe_handler
        self._arm_midnight()
        self._arm_probe()

    @callback
    def async_stop(self) -> None:
        """타이머를 멈추고 더는 요청을 허락하지 않는다."""
        self._stopped = True
        for unsub in (self._unsub_probe, self._unsub_midnight):
            if unsub is not None:
                unsub()
        self._unsub_probe = self._unsub_midnight = None
        self._changed.set()

    @callback
    def async_add_listener(self, listener: CALLBACK_TYPE) -> CALLBACK_TYPE:
        """상태가 바뀔 때 부를 함수를 등록한다."""
        self._listeners.append(listener)
        return lambda: self._listeners.remove(listener)

    @callback
    def _notify(self) -> None:
        for listener in list(self._listeners):
            listener()

    @callback
    def _arm_midnight(self) -> None:
        @callback
        def _midnight(_now_dt: datetime.datetime) -> None:
            self._roll_day(_now())
            self._save()
            self._arm_midnight()
            self._notify()

        at = _next_kst(_now(), datetime.time(0, 0)) + 1
        self._unsub_midnight = async_track_point_in_utc_time(
            self._hass, _midnight, dt_util.utc_from_timestamp(at)
        )

    # -- 요청 허락 -----------------------------------------------------------

    async def async_admit(self, scope: RequestScope) -> None:
        """요청을 보내도 될 때까지 기다린다. 보낼 수 없으면 예외를 낸다.

        동시에 보내는 요청은 차단까지 남은 실패 횟수를 넘기지 않는다. 서버가
        응답하지 않을 때 한꺼번에 보낸 요청이 모두 실패하는 것을 막기 위해서다.
        같은 서비스도 한 번에 하나만 보내, 403을 받은 서비스를 다른 지역이 다시
        부르지 않게 한다.
        """
        while True:
            now = _now()
            reason = self._refusal(scope, now)
            if reason is not None:
                raise KmaRequestBlockedError(scope.service, reason)
            allowed = max(1, FAILURE_LIMIT - self._failures)
            if scope.service not in self._in_flight and len(self._in_flight) < allowed:
                break
            self._changed.clear()
            await self._changed.wait()

        if scope.probe:
            self._probe_allowed = False
        self._in_flight.add(scope.service)
        self._counts[scope.service] = self._counts.get(scope.service, 0) + 1
        self._calls[scope.target] = now
        if self.calls_today == self.limit:
            _LOGGER.warning(
                "하루 호출 한도 %d회에 도달해 자정(KST)까지 요청을 멈춥니다.",
                self.limit,
            )
        self._save()
        self._notify()

    @callback
    def finish(
        self, scope: RequestScope, *, completed: bool, error: KmaApiError | None
    ) -> None:
        """요청 결과를 반영한다. completed=False면 취소되어 결과를 모르는 요청이다."""
        self._in_flight.discard(scope.service)
        self._changed.set()
        if not completed:
            return
        now = _now()
        if isinstance(error, KmaConnectionError):
            self._failures += 1
            if not self._open and self._failures >= FAILURE_LIMIT:
                self._open_breaker(now, f"연결 실패가 {FAILURE_LIMIT}회 이어져")
        elif isinstance(error, KmaRateLimitError):
            if not self._open:
                self._open_breaker(now, "HTTP 429 응답을 받아")
        else:
            self._failures = 0
            if isinstance(error, KmaInvalidKeyError):
                self._set_auth_error()
            elif isinstance(error, KmaActivationRequiredError):
                self._refused_until[scope.service] = now + REFUSED_WAIT
            elif error is None:
                self._last_success = now
            # 502/503/504는 서버가 아직 정상이 아니라는 뜻이라 복구로 보지 않는다.
            if self._open and scope.probe and not isinstance(error, KmaTransientError):
                self._close_breaker(now)
        self._save()
        self._notify()

    def _refusal(self, scope: RequestScope, now: float) -> str | None:
        """이 요청을 보내면 안 되는 이유. 보내도 되면 None."""
        self._roll_day(now)
        service = scope.service
        if self._stopped:
            return DISABLED
        if service != SERVICE_AUTH:
            if service != SERVICE_AWS and service not in self._services:
                return DISABLED
            if self._auth_error:
                return AUTH_ERROR
            if self.is_refused(service):
                return NOT_APPLIED
        if self._open and not (scope.probe and self._probe_allowed):
            return BLOCKED
        reserve = 0 if service in (SERVICE_NCST, SERVICE_AUTH) else self._reserve
        if self.calls_today >= self.limit - reserve:
            return DAILY_LIMIT
        return None

    def refusal(self, service: str) -> str | None:
        """지금 이 서비스를 부를 수 없는 이유. 부를 수 있으면 None."""
        return self._refusal(RequestScope(service, service), _now())

    def is_refused(self, service: str) -> bool:
        """활용신청이 필요하다는 응답(403) 뒤 24시간이 지나지 않았는지."""
        return self._refused_until.get(service, 0) > _now()

    @callback
    def async_clear_refusals(self) -> set[str]:
        """403 대기를 모두 해제하고, 해제한 서비스를 돌려준다."""
        cleared = {
            service for service in self._refused_until if self.is_refused(service)
        }
        self._refused_until.clear()
        self._save()
        self._notify()
        return cleared

    # -- 하루 호출 수 ---------------------------------------------------------

    def _roll_day(self, now: float) -> None:
        day = _kst(now).date().isoformat()
        if day == self._day:
            return
        # 시계가 뒤로 바뀐 경우에는 호출 수를 지우지 않는다.
        if day > self._day:
            self._counts = {}
        self._day = day

    @property
    def calls_today(self) -> int:
        """오늘(KST) 보낸 요청 수."""
        return sum(self._counts.values())

    @property
    def calls_by_service(self) -> dict[str, int]:
        """오늘(KST) 서비스별 요청 수."""
        return dict(self._counts)

    @property
    def only_current_conditions(self) -> bool:
        """남은 호출을 초단기실황에만 쓰는 중인지."""
        return self.limit - self._reserve <= self.calls_today < self.limit

    # -- 연결 상태 -----------------------------------------------------------

    @property
    def status(self) -> str:
        """연결 상태 진단 센서 값."""
        if self._auth_error:
            return AUTH_ERROR
        if self._open:
            return BLOCKED
        if self.calls_today >= self.limit:
            return DAILY_LIMIT
        return "ok"

    @property
    def next_attempt(self) -> datetime.datetime | None:
        """요청이 멈춰 있을 때 다음으로 시도할 시각."""
        if self._auth_error:
            return None
        if self._open and self._next_probe is not None:
            return dt_util.utc_from_timestamp(self._next_probe)
        if self.calls_today >= self.limit:
            return dt_util.utc_from_timestamp(_next_kst(_now(), datetime.time(0, 0)))
        return None

    @property
    def last_success(self) -> datetime.datetime | None:
        """마지막으로 정상 응답을 받은 시각."""
        if self._last_success is None:
            return None
        return dt_util.utc_from_timestamp(self._last_success)

    @property
    def auth_error(self) -> bool:
        """인증키가 거부되어 멈춘 상태인지."""
        return self._auth_error

    @callback
    def _set_auth_error(self) -> None:
        if self._auth_error:
            return
        self._auth_error = True
        _LOGGER.warning(
            "인증키가 유효하지 않아 모든 요청을 멈춥니다. 다시 인증해 주세요."
        )
        self._entry.async_start_reauth(self._hass)

    @callback
    def async_clear_auth_error(self) -> None:
        """재인증에 성공해 요청을 다시 허용한다."""
        self._auth_error = False
        self._save()
        self._notify()

    @property
    def resumed_at(self) -> float | None:
        """차단이 풀린 시각. 이보다 앞선 슬롯은 뒤늦게 채우지 않는다."""
        return self._resumed_at

    @callback
    def _open_breaker(self, now: float, cause: str) -> None:
        self._open = True
        self._probe_stage = _PROBE_FIRST
        self._next_probe = now + FIRST_PROBE_DELAY
        _LOGGER.warning(
            "%s 기상청 요청을 모두 멈춥니다. %s에 한 번 확인합니다.",
            cause,
            _kst(self._next_probe).strftime("%m-%d %H:%M KST"),
        )
        self._arm_probe()

    @callback
    def _close_breaker(self, now: float) -> None:
        self._open = False
        self._next_probe = None
        self._resumed_at = now
        if self._unsub_probe is not None:
            self._unsub_probe()
            self._unsub_probe = None
        _LOGGER.info("기상청에 다시 연결되어 정해진 시각부터 요청을 재개합니다.")

    def _advance_probe(self, now: float) -> None:
        """이번 확인이 실패할 경우의 다음 확인 시각을 정한다."""
        in_window = MIDNIGHT_PROBE_FROM <= _kst(now).time() < MIDNIGHT_PROBE_UNTIL
        if self._probe_stage == _PROBE_FIRST and not in_window:
            self._probe_stage = _PROBE_MIDNIGHT
            self._next_probe = _next_kst(now, MIDNIGHT_PROBE_FROM) + random.uniform(
                0, 20 * 60
            )
        else:
            self._probe_stage = _PROBE_LATER
            self._next_probe = now + LATER_PROBE_DELAY

    @callback
    def _arm_probe(self) -> None:
        if self._unsub_probe is not None:
            self._unsub_probe()
            self._unsub_probe = None
        if self._probe_handler is None or not self._open or self._next_probe is None:
            return

        @callback
        def _fire(_now_dt: datetime.datetime) -> None:
            self._unsub_probe = None
            self._entry.async_create_background_task(
                self._hass, self._async_probe(), f"{DOMAIN} probe"
            )

        at = max(self._next_probe, _now() + 1)
        self._unsub_probe = async_track_point_in_utc_time(
            self._hass, _fire, dt_util.utc_from_timestamp(at)
        )

    async def _async_probe(self) -> None:
        """요청 하나로 연결이 복구됐는지 확인한다.

        다음 확인 시각을 먼저 저장하므로, 확인 중에 재시작해도 다시 보내지 않는다.
        """
        if self._stopped or not self._open or self._probe_handler is None:
            return
        self._advance_probe(_now())
        self._arm_probe()
        await self._store.async_save(self._as_dict())
        self._probe_allowed = True
        try:
            await self._probe_handler()
        finally:
            self._probe_allowed = False
        self._notify()

    # -- 대상별 기록 ----------------------------------------------------------

    def last_call(self, target: str) -> float | None:
        """대상을 마지막으로 호출한 시각."""
        return self._calls.get(target)

    @callback
    def bind(self, prefix: str, signature: str) -> None:
        """묶음의 조회 조건을 기록한다. 지역이 바뀌었으면 이전 기록을 버린다."""
        if self._signatures.get(prefix, signature) != signature:
            self._forget(prefix)
        self._signatures[prefix] = signature

    @callback
    def prune(self, prefixes: Iterable[str]) -> None:
        """삭제된 지역의 기록을 지운다."""
        for prefix in set(self._signatures) - set(prefixes):
            self._forget(prefix)
            del self._signatures[prefix]
        self._save()

    def _forget(self, prefix: str) -> None:
        for records in (self._calls, self._results, self._images):
            for target in [t for t in records if t.startswith(f"{prefix}:")]:
                del records[target]

    @callback
    def remember(self, target: str, status: str) -> None:
        """대상의 마지막 결과를 기록한다."""
        self._results.setdefault(target, {})["status"] = status
        self._save()

    @callback
    def remember_value(self, target: str, value: Any) -> None:
        """대상에서 받은 자료를 저장한다."""
        try:
            record = {"at": _now(), "value": encode(value)}
        except TypeError as err:
            _LOGGER.debug("%s 자료를 저장하지 않습니다: %s", target, err)
            return
        if isinstance(value, ImageBinary):
            self._images[target] = record
            if not self._stopped:
                self._image_store.async_delay_save(lambda: self._images, SAVE_DELAY)
            return
        self._results.setdefault(target, {}).update(record)
        self._save()

    def recall_status(self, target: str) -> str | None:
        """저장된 마지막 결과."""
        return self._results.get(target, {}).get("status")

    def recall_value(self, target: str) -> tuple[Any, float] | None:
        """저장된 자료와 받은 시각. 없거나 하루가 지났거나 읽을 수 없으면 None."""
        record = self._images.get(target) or self._results.get(target, {})
        if "value" not in record or _now() - record["at"] > RESTORE_MAX_AGE:
            return None
        try:
            return decode(record["value"]), record["at"]
        except KeyError, TypeError, ValueError:
            # 자료 구조가 바뀐 버전으로 올린 경우. 다음 갱신에서 새로 받게 한다.
            _LOGGER.debug("%s 저장 자료를 읽을 수 없어 버립니다.", target)
            self._calls.pop(target, None)
            return None

    def as_diagnostics(self) -> dict[str, Any]:
        """진단 파일에 담을 요약. 인증키와 받은 자료는 넣지 않는다."""
        next_attempt = self.next_attempt
        last_success = self.last_success
        return {
            "status": self.status,
            "next_attempt": next_attempt.isoformat() if next_attempt else None,
            "last_success": last_success.isoformat() if last_success else None,
            "calls_today": self.calls_today,
            "calls_by_service": self.calls_by_service,
            "daily_limit": self.limit,
            "refused_until": {
                service: _kst(until).isoformat()
                for service, until in self._refused_until.items()
            },
        }


def _past(value: float | None, now: float) -> float | None:
    return value if value is not None and value <= now else None


def _store_key(entry_id: str) -> str:
    return f"{DOMAIN}.{entry_id}"


def _image_store_key(entry_id: str) -> str:
    return f"{DOMAIN}.{entry_id}.images"


async def async_get_guard(hass: HomeAssistant, entry: ConfigEntry) -> RequestGuard:
    """로드된 항목이면 쓰고 있는 보호 장치를, 아니면 저장된 상태로 새로 만들어 준다."""
    if (guard := hass.data.get(DATA_GUARDS, {}).get(entry.entry_id)) is not None:
        return guard
    guard = RequestGuard(hass, entry)
    await guard.async_load()
    return guard


async def async_remove_storage(hass: HomeAssistant, entry_id: str) -> None:
    """설정 항목을 지울 때 저장 파일도 지운다."""
    for key in (_store_key(entry_id), _image_store_key(entry_id)):
        await Store(hass, STORAGE_VERSION, key).async_remove()
