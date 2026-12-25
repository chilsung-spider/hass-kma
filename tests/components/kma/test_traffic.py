"""How many requests the integration sends, and when, over simulated days.

Everything here runs the real config entry against KmaServer, which replaces the HTTP
session, so the counts are what apihub.kma.go.kr would see. All values are invented.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import traceback
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import quote, quote_plus

import pytest
from homeassistant.config_entries import SOURCE_REAUTH, ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.kma.api import KmaApiClient, KmaConnectionError
from custom_components.kma.const import (
    ALL_SERVICES,
    API_STATUS_HUB_KEYS,
    API_STATUS_IMAGE_KEYS,
    CONF_AWS_STATION_ID,
    CONF_DAILY_LIMIT,
    CONF_SCAN_INTERVAL,
    CONF_SERVICES,
    DEFAULT_SERVICES,
    DOMAIN,
    SUBENTRY_TYPE_AWS_STATION,
    SUBENTRY_TYPE_ZONE,
)

from .kma_server import (
    CONNECT_ERROR,
    KST,
    TIMEOUT,
    Clock,
    KmaServer,
    Reply,
    invalid_key,
    refused,
    typ02,
)

AUTH_KEY = "invented+key/for=tests"
# A Tuesday in winter, 00:00 KST.
MIDNIGHT = datetime.datetime(2027, 1, 12, tzinfo=KST)
ZONE = {
    "subentry_id": "sub_zone_home",
    "subentry_type": SUBENTRY_TYPE_ZONE,
    "title": "Home",
    "unique_id": "zone.home",
    "data": {
        "zone_id": "zone.home",
        "zone_name": "Home",
        "latitude": 37.5,
        "longitude": 127.0,
        "nx": 60,
        "ny": 127,
        "land_reg": "11B10101",
        "marine_reg": "12A20100",
    },
}
AWS_STATION = {
    "subentry_id": "sub_aws_108",
    "subentry_type": SUBENTRY_TYPE_AWS_STATION,
    "title": "서울 (108)",
    "unique_id": "108",
    "data": {CONF_AWS_STATION_ID: 108},
}
TEMPERATURE = "sensor.home_temperature"
STATUS = "sensor.gisangceong_apihub_connection_status"
CALLS = "sensor.gisangceong_apihub_calls_today"
LAST_SUCCESS = "sensor.gisangceong_apihub_last_successful_update"
REFRESH = "button.home_manual_refresh"
RECHECK = "button.gisangceong_apihub_recheck_api_access"


def at(hour: int, minute: int = 0, *, day: int = 0) -> datetime.datetime:
    """A KST time on the first simulated day, or a number of days later."""
    return MIDNIGHT + datetime.timedelta(days=day, hours=hour, minutes=minute)


@pytest.fixture
def server() -> KmaServer:
    return KmaServer()


@pytest.fixture
async def clock(
    hass: HomeAssistant, freezer: Any, server: KmaServer
) -> AsyncIterator[Clock]:
    """Simulated time, with every HTTP request going to the stand-in server."""
    await hass.config.async_set_time_zone("Asia/Seoul")
    freezer.move_to(MIDNIGHT)
    with (
        patch("custom_components.kma.async_get_clientsession", return_value=server),
        patch(
            "custom_components.kma.config_flow.async_get_clientsession",
            return_value=server,
        ),
    ):
        yield Clock(hass, freezer)


async def start(
    hass: HomeAssistant,
    options: dict[str, Any] | None = None,
    subentries: list[dict[str, Any]] | None = None,
    **kwargs: Any,
) -> MockConfigEntry:
    """Set up an entry with one zone and, unless given, the default options."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="기상청 APIhub",
        data={"auth_key": AUTH_KEY},
        options=options or {},
        unique_id=AUTH_KEY,
        subentries_data=subentries or [ZONE],
        **{"minor_version": 2, **kwargs},
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    assert entry.state is ConfigEntryState.LOADED
    return entry


async def press(hass: HomeAssistant, clock: Clock, entity_id: str) -> None:
    await hass.services.async_call(
        "button", "press", {"entity_id": entity_id}, blocking=True
    )
    # Home Assistant holds back a second refresh for up to 10 seconds.
    await clock.forward(seconds=11, step=11)


async def reload(hass: HomeAssistant, clock: Clock, entry: MockConfigEntry) -> None:
    assert await hass.config_entries.async_reload(entry.entry_id)
    await clock.settle()


def state(hass: HomeAssistant, entity_id: str) -> str:
    found = hass.states.get(entity_id)
    assert found is not None, entity_id
    return found.state


# -- 1. A normal day -----------------------------------------------------------


async def test_normal_day_stays_under_90_requests(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """Defaults: 84 requests a day, and none to a service that is off."""
    await start(hass)
    await clock.to(at(0, day=1))
    first_day = len(server.requests)
    assert first_day <= 90
    assert set(server.counts()) == set(DEFAULT_SERVICES)

    await clock.to(at(0, day=2))
    assert server.counts(since=first_day) == {
        "ncst": 24,
        "ultra": 24,
        "warning_now": 24,
        "village_forecast": 8,
        "land_forecast": 4,
    }


async def test_calls_land_at_ten_to_the_hour(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """Hourly calls at about :50, village at least 15 minutes after each issue."""
    await start(hass)
    await clock.to(at(1))
    started = len(server.requests)
    await clock.to(at(1, day=1))

    later = server.requests[started:]
    # Offset up to 3 minutes, plus this test's one-minute steps.
    assert all(50 <= request.at.minute <= 54 for request in later)
    villages = [r for r in later if r.service == "village_forecast"]
    assert [r.at.hour for r in villages] == [2, 5, 8, 11, 14, 17, 20, 23]
    # Each of them asks for the forecast issued that hour.
    assert [r.params["base_time"] for r in villages] == [
        f"{hour:02d}00" for hour in (2, 5, 8, 11, 14, 17, 20, 23)
    ]


async def test_offset_is_fixed_per_installation(
    hass: HomeAssistant,
    clock: Clock,
    hass_storage: dict[str, Any],
) -> None:
    entry = await start(hass)
    await clock.forward(seconds=5, step=5)
    offset = hass_storage[f"kma.{entry.entry_id}"]["data"]["offset"]
    assert 0 <= offset <= 180
    for _ in range(3):
        await reload(hass, clock, entry)
        assert hass.data[DOMAIN][entry.entry_id]["guard"].offset == offset


async def test_empty_village_forecast_tries_one_earlier_issue(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    server.replies["village_forecast"] = typ02([], code="03")
    await clock.to(at(9), step=3600)
    await start(hass)
    assert [
        r.params["base_time"]
        for r in server.requests
        if r.service == "village_forecast"
    ] == ["0800", "0500"]


# -- 2. A server that times out all day ----------------------------------------


@pytest.mark.parametrize("hour", [0, 9, 23])
async def test_unreachable_server_gets_at_most_10_requests_a_day(
    hass: HomeAssistant,
    clock: Clock,
    server: KmaServer,
    caplog: pytest.LogCaptureFixture,
    hour: int,
) -> None:
    server.replies["*"] = TIMEOUT
    await clock.to(at(hour), step=3600)
    await start(hass)
    await clock.to(at(hour, day=1))

    assert len(server.requests) <= 10
    assert state(hass, STATUS) == "blocked"
    warnings = [
        r
        for r in caplog.records
        if r.name.startswith("custom_components.kma") and r.levelno >= logging.WARNING
    ]
    assert len(warnings) == 1


async def test_server_lost_during_the_day(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """From a normal running state: 3 failures, then only the probes."""
    await start(hass)
    await clock.to(at(12))
    server.replies["*"] = CONNECT_ERROR
    before = len(server.requests)
    await clock.to(at(12, day=1))
    lost = server.requests[before:]

    assert len(lost) <= 10
    probes = lost[3:]
    assert {r.service for r in probes} == {"ncst"}
    assert probes[0].at - lost[2].at <= datetime.timedelta(minutes=32)
    assert at(0, 10, day=1) <= probes[1].at <= at(0, 31, day=1)
    gap = probes[2].at - probes[1].at
    assert datetime.timedelta(hours=6) <= gap <= datetime.timedelta(hours=6, minutes=2)


async def test_http_429_stops_everything_at_once(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    await start(hass)
    await clock.to(at(3))
    server.replies["*"] = Reply("", 429)
    before = len(server.requests)
    await clock.to(at(4, 15))
    # At most the three already on their way, then nothing until the probe.
    batch = [r for r in server.requests[before:] if r.at < at(3, 58)]
    assert 1 <= len(batch) <= 3
    assert state(hass, STATUS) == "blocked"
    assert len(server.requests) == before + len(batch)


# -- 3. The breaker opens during a batch ---------------------------------------


async def test_queued_requests_are_not_sent_once_the_breaker_opens(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """29 services want to start together; only the first three reach the network."""
    server.replies["*"] = TIMEOUT
    server.gate = asyncio.Event()
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={"auth_key": AUTH_KEY},
        options={CONF_SERVICES: ALL_SERVICES},
        minor_version=2,
        unique_id=AUTH_KEY,
        subentries_data=[ZONE],
    )
    entry.add_to_hass(hass)
    setup = hass.async_create_task(hass.config_entries.async_setup(entry.entry_id))
    for _ in range(50):
        await asyncio.sleep(0)
    assert len(server.requests) == 3

    server.gate.set()
    assert await setup
    await clock.settle()
    assert len(server.requests) == 3
    assert state(hass, STATUS) == "blocked"


# -- 4. Recovery after midnight ------------------------------------------------


async def test_probe_after_midnight_restores_normal_updates(
    hass: HomeAssistant,
    clock: Clock,
    server: KmaServer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO)
    await start(hass)
    await clock.to(at(20))
    server.replies["*"] = TIMEOUT
    await clock.to(at(0, 5, day=1))
    blocked = hass.states.get(STATUS)
    assert blocked is not None and blocked.state == "blocked"
    next_attempt = datetime.datetime.fromisoformat(blocked.attributes["next_attempt"])
    assert at(0, 10, day=1) <= next_attempt <= at(0, 30, day=1)

    server.replies.clear()
    before = len(server.requests)
    await clock.to(at(0, 45, day=1))
    # One probe, and no burst of missed calls after it.
    assert server.counts(since=before) == {"ncst": 1}
    assert state(hass, STATUS) == "ok"
    assert state(hass, TEMPERATURE) == "7.5"

    await clock.to(at(1, day=1))
    assert server.counts(since=before) == {"ncst": 2, "ultra": 1, "warning_now": 1}
    before = len(server.requests)
    await clock.to(at(1, day=2))
    assert sum(server.counts(since=before).values()) == 84

    messages = [r.getMessage() for r in caplog.records]
    assert sum("기상청 요청을 모두 멈춥니다" in m for m in messages) == 1
    assert sum("다시 연결되어" in m for m in messages) == 1


async def test_probe_uses_the_first_enabled_service_without_ncst(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    server.replies["*"] = TIMEOUT
    services = ["land_forecast", "warning_now", "earthquake", "typhoon"]
    await start(hass, {CONF_SERVICES: services})
    before = len(server.requests)
    await clock.forward(minutes=35)
    assert server.counts(since=before) == {"land_forecast": 1}


async def test_blocked_state_survives_a_restart(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    server.replies["*"] = TIMEOUT
    entry = await start(hass)
    before = len(server.requests)
    for _ in range(5):
        await reload(hass, clock, entry)
        await clock.forward(minutes=2)
    assert len(server.requests) == before
    assert state(hass, STATUS) == "blocked"
    await clock.forward(minutes=25)
    assert server.counts(since=before) == {"ncst": 1}


@pytest.mark.parametrize("status", [502, 503, 504])
async def test_gateway_error_is_retried_once_for_that_service(
    hass: HomeAssistant, clock: Clock, server: KmaServer, status: int
) -> None:
    await start(hass)
    await clock.to(at(3, 30))
    server.replies["ultra"] = Reply("", status)
    before = len(server.requests)
    await clock.to(at(4, 40))
    assert server.counts(since=before) == {"ncst": 1, "ultra": 2, "warning_now": 1}
    first, second = [t for t in server.times("ultra") if t > at(3, 30)]
    assert datetime.timedelta(minutes=5) <= second - first
    assert second - first <= datetime.timedelta(minutes=7)
    assert state(hass, STATUS) == "ok"


# -- 5. A service that needs an application ------------------------------------


async def test_refused_service_is_called_once_in_24_hours(
    hass: HomeAssistant,
    clock: Clock,
    server: KmaServer,
    hass_storage: dict[str, Any],
) -> None:
    server.replies["land_forecast"] = refused()
    services = [*DEFAULT_SERVICES, "marine_forecast"]
    await clock.to(at(6), step=3600)
    entry = await start(hass, {CONF_SERVICES: services})
    await clock.to(at(9))
    # Already saved, so it also survives a restart that skips a clean shutdown.
    saved = hass_storage[f"kma.{entry.entry_id}"]["data"]
    assert "land_forecast" in saved["refused_until"]
    await reload(hass, clock, entry)
    # Changing the options does not clear the wait either.
    hass.config_entries.async_update_entry(
        entry, options={CONF_SERVICES: DEFAULT_SERVICES}
    )
    await clock.settle()
    await clock.to(at(5, 55, day=1))
    assert server.counts()["land_forecast"] == 1
    status = "binary_sensor.gisangceong_apihub_land_forecast_api"
    assert hass.states.get(status).attributes["status"] == "not_applied"

    server.replies.clear()
    # The wait ended at 06:00; the next regular call is only due at 11:50.
    await clock.to(at(11, 30, day=1))
    assert server.counts()["land_forecast"] == 2
    assert hass.states.get(status).attributes["status"] == "ok"


async def test_recheck_button_clears_the_wait(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    server.replies["land_forecast"] = refused()
    await start(hass)
    await clock.forward(minutes=15)
    server.replies.clear()
    before = len(server.requests)
    await press(hass, clock, RECHECK)
    assert server.counts(since=before) == {"land_forecast": 1}
    # Nothing is refused any more, so pressing again does nothing.
    await press(hass, clock, RECHECK)
    assert len(server.requests) == before + 1


async def test_invalid_key_stops_all_calls_and_asks_for_a_new_one(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    entry = await start(hass)
    await clock.to(at(3))
    server.replies["*"] = invalid_key()
    before = len(server.requests)
    await clock.to(at(3, day=1))
    assert len(server.requests) - before <= 3
    assert state(hass, STATUS) == "auth_error"

    # Still asked for after a restart.
    await reload(hass, clock, entry)
    flows = hass.config_entries.flow.async_progress_by_handler(DOMAIN)
    assert [flow["context"]["source"] for flow in flows] == [SOURCE_REAUTH]

    flow_id = flows[0]["flow_id"]
    before = len(server.requests)
    result = await hass.config_entries.flow.async_configure(
        flow_id, {"auth_key": "still-wrong"}
    )
    assert result["errors"] == {"base": "invalid_auth"}
    assert state(hass, STATUS) == "auth_error"

    server.replies.clear()
    result = await hass.config_entries.flow.async_configure(
        flow_id, {"auth_key": "new-invented-key"}
    )
    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reauth_successful"
    await clock.settle()
    assert entry.data["auth_key"] == "new-invented-key"
    assert state(hass, STATUS) == "ok"
    # Both checks count towards the daily limit.
    assert server.counts(since=before)["auth"] == 2
    assert hass.states.get(CALLS).attributes["by_service"]["auth"] == 2


# -- 6. The daily limit --------------------------------------------------------


async def test_daily_limit_holds_under_presses_reloads_and_restarts(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    entry = await start(hass, {CONF_DAILY_LIMIT: 100})
    while datetime.datetime.now(KST) < at(23, 30):
        await press(hass, clock, REFRESH)
        await press(hass, clock, REFRESH)
        await reload(hass, clock, entry)
        await clock.forward(minutes=12, step=360)

    today = [r for r in server.requests if r.at < at(0, day=1)]
    assert len(today) == 100
    assert state(hass, STATUS) == "daily_limit"
    assert state(hass, CALLS) == "100"
    # The last 50 went to current conditions only.
    assert {r.service for r in today[50:]} == {"ncst"}

    await clock.to(at(1, day=1))
    assert len(server.requests) > 100
    assert state(hass, STATUS) == "ok"


async def test_refresh_button_fetches_a_service_once_in_10_minutes(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    await clock.to(at(3), step=3600)
    await start(hass)
    for _ in range(20):
        await press(hass, clock, REFRESH)
    # 5 at startup; the presses cover less than 10 minutes.
    assert len(server.requests) == 5
    await clock.to(at(3, 11))
    await press(hass, clock, REFRESH)
    assert len(server.requests) == 10


async def test_aws_station_counts_and_obeys_the_breaker(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    await start(hass, {CONF_DAILY_LIMIT: 1000}, [ZONE, AWS_STATION])
    await clock.to(at(2))
    aws = server.counts()["aws"]
    assert 20 <= aws <= 24
    assert hass.states.get(CALLS).attributes["by_service"]["aws"] == aws
    assert state(hass, CALLS) == str(len(server.requests))

    server.replies["*"] = TIMEOUT
    before = len(server.requests)
    await clock.to(at(12))
    assert len(server.requests) - before <= 5


# -- 7. The interval option ----------------------------------------------------


async def test_interval_applies_to_images_and_hub_services(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    services = ["ncst", *API_STATUS_IMAGE_KEYS, *API_STATUS_HUB_KEYS]
    entry = await start(hass, {CONF_SERVICES: services, CONF_DAILY_LIMIT: 1000})
    await clock.to(at(1))
    before = len(server.requests)
    await clock.to(at(1, day=1))
    assert server.counts(since=before) == {
        "ncst": 24,
        **dict.fromkeys([*API_STATUS_IMAGE_KEYS, *API_STATUS_HUB_KEYS], 8),
    }

    hass.config_entries.async_update_entry(
        entry, options={**entry.options, CONF_SCAN_INTERVAL: 720}
    )
    await clock.settle()
    before = len(server.requests)
    await clock.to(at(1, day=2))
    assert server.counts(since=before) == dict.fromkeys(services, 2)


async def test_interval_cannot_speed_a_service_up(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """A stored value below the minimum does not lead to more calls."""
    await start(hass, {CONF_SCAN_INTERVAL: 5})
    await clock.to(at(1))
    before = len(server.requests)
    await clock.to(at(1, day=1))
    assert len(server.requests) - before == 84


# -- 8. Upgrading from 2.2.1 ---------------------------------------------------


async def test_entry_from_2_2_1_keeps_its_entities(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    """The entity list was recorded by running 2.2.1 itself."""
    fixture = Path(__file__).parents[2] / "fixtures" / "entities_2_2_1.json"
    old = json.loads(fixture.read_text(encoding="utf-8"))["entities"]
    registry = er.async_get(hass)
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="기상청 APIhub",
        data={"auth_key": AUTH_KEY},
        options={CONF_SCAN_INTERVAL: 180},
        version=1,
        minor_version=1,
        unique_id=AUTH_KEY,
        subentries_data=[ZONE, AWS_STATION],
    )
    entry.add_to_hass(hass)
    for item in old:
        subentry_id = next(
            (s for s in entry.subentries if item["unique_id"].startswith(s)), None
        )
        registry.async_get_or_create(
            item["domain"],
            DOMAIN,
            item["unique_id"].format(entry_id=entry.entry_id),
            config_entry=entry,
            config_subentry_id=subentry_id,
            suggested_object_id=item["entity_id"].split(".")[1],
        )

    assert await hass.config_entries.async_setup(entry.entry_id)
    await clock.settle()
    assert entry.state is ConfigEntryState.LOADED
    # The saved interval is reset once; without a saved selection the defaults apply.
    assert entry.options == {CONF_SCAN_INTERVAL: 60}
    assert set(server.counts()) == {*DEFAULT_SERVICES, "aws"}

    def registered() -> dict[tuple[str, str], str]:
        return {
            (e.domain, e.unique_id.replace(entry.entry_id, "{entry_id}")): e.entity_id
            for e in er.async_entries_for_config_entry(registry, entry.entry_id)
        }

    expected = {(i["domain"], i["unique_id"]): i["entity_id"] for i in old}
    assert expected.items() <= registered().items()
    assert state(hass, TEMPERATURE) == "7.5"

    # Turning everything back on revives every old entity under its old ID.
    hass.config_entries.async_update_entry(
        entry, options={CONF_SERVICES: ALL_SERVICES, CONF_SCAN_INTERVAL: 120}
    )
    await clock.settle()
    assert expected.items() <= registered().items()
    live = {e.entity_id for e in registry.entities.values() if not e.disabled}
    assert {i["entity_id"] for i in old} <= live
    assert all(hass.states.get(i["entity_id"]) is not None for i in old)

    # The reset happened once: the new value stays.
    await reload(hass, clock, entry)
    assert entry.options[CONF_SCAN_INTERVAL] == 120


async def test_only_entities_of_enabled_services_are_created(
    hass: HomeAssistant, clock: Clock
) -> None:
    entry = await start(hass)
    entities = {
        e.entity_id
        for e in er.async_entries_for_config_entry(er.async_get(hass), entry.entry_id)
    }
    assert TEMPERATURE in entities
    assert "weather.home" in entities
    assert not any(e.startswith("image.") for e in entities)
    assert not any(
        word in e
        for e in entities
        for word in ("pm10", "pollen", "uv_index", "typhoon", "earthquake", "marine")
    )
    store = hass.data[DOMAIN][entry.entry_id]
    assert store["image_coordinator"] is None
    assert store["hub_coordinator"] is None


# -- Restarts and stored data --------------------------------------------------


async def test_restart_needs_no_calls_for_current_data(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    entry = await start(hass)
    await clock.to(at(10))
    before = len(server.requests)
    calls = state(hass, CALLS)
    last_success = state(hass, LAST_SUCCESS)

    for _ in range(5):
        await reload(hass, clock, entry)
    assert len(server.requests) == before
    assert state(hass, TEMPERATURE) == "7.5"
    assert state(hass, CALLS) == calls
    assert state(hass, LAST_SUCCESS) == last_success
    forecast = await hass.services.async_call(
        "weather",
        "get_forecasts",
        {"entity_id": "weather.home", "type": "hourly"},
        blocking=True,
        return_response=True,
    )
    assert len(forecast["weather.home"]["forecast"]) > 48


# -- 9. Old data ---------------------------------------------------------------


async def test_current_conditions_age_to_forecast_then_unavailable(
    hass: HomeAssistant, clock: Clock, server: KmaServer
) -> None:
    await start(hass)
    await clock.to(at(12))
    temperature = hass.states.get(TEMPERATURE)
    assert temperature.state == "7.5"
    # Fetched at 11:50, observed at 11:00.
    assert temperature.attributes["observed_at"] == at(11).isoformat()
    assert hass.states.get("weather.home").attributes["observed_at"] == (
        at(11).isoformat()
    )

    server.replies["*"] = TIMEOUT
    await clock.to(at(13, 55))
    assert state(hass, TEMPERATURE) == "7.5"
    # More than 3 hours old: the forecast for the current hour takes over.
    await clock.to(at(14, 15))
    temperature = hass.states.get(TEMPERATURE)
    assert temperature.state == "-3.0"
    assert temperature.attributes["observed_at"] is None
    assert state(hass, "sensor.home_current_data_source") == "village"

    # The last forecast was issued at 11:00 and covers 72 hours.
    await clock.to(at(11, 30, day=3), step=600)
    assert state(hass, TEMPERATURE) == "-3.0"
    await clock.to(at(12, 15, day=3), step=600)
    assert state(hass, TEMPERATURE) == "unavailable"
    assert state(hass, "weather.home") == "unavailable"


async def test_optional_services_can_all_be_absent(
    hass: HomeAssistant, clock: Clock
) -> None:
    await start(hass, {CONF_SERVICES: ["ncst"]})
    assert state(hass, TEMPERATURE) == "7.5"
    assert state(hass, "sensor.home_apparent_temperature") not in (
        "unknown",
        "unavailable",
    )
    assert state(hass, "weather.home") != "unavailable"


# -- 10. The API key stays out of the logs -------------------------------------


@pytest.mark.parametrize(
    "reply",
    [
        TIMEOUT,
        CONNECT_ERROR,
        invalid_key(),
        refused(),
        Reply("", 503),
        Reply(f"authKey={AUTH_KEY}", 500),
        lambda r: (
            Reply(json.dumps({"result": {"message": r.params["authKey"]}}), 200)
            if "authKey" in r.params
            else Reply()
        ),
        Reply("not json", 200, "application/json"),
    ],
)
async def test_api_key_never_reaches_the_log(
    hass: HomeAssistant,
    clock: Clock,
    server: KmaServer,
    caplog: pytest.LogCaptureFixture,
    reply: Any,
) -> None:
    caplog.set_level(logging.DEBUG)
    server.replies["*"] = reply
    await start(
        hass,
        {CONF_SERVICES: ALL_SERVICES, CONF_DAILY_LIMIT: 1000},
        [ZONE, AWS_STATION],
    )
    await clock.forward(hours=2)
    assert server.requests
    assert all(r.params.get("authKey", AUTH_KEY) == AUTH_KEY for r in server.requests)

    logged = caplog.text + "".join(
        str(record.__dict__)
        for record in caplog.records
        if record.name.startswith("custom_components.kma")
    )
    for form in {
        AUTH_KEY,
        quote(AUTH_KEY),
        quote(AUTH_KEY, safe=""),
        quote_plus(AUTH_KEY),
    }:
        assert form not in logged


async def test_connection_error_has_no_chained_exception(server: KmaServer) -> None:
    """A traceback would print the original aiohttp error, URL and key included."""
    server.replies["*"] = CONNECT_ERROR
    client = KmaApiClient(server, AUTH_KEY)
    with pytest.raises(KmaConnectionError) as raised:
        await client.async_get_ultra_ncst(60, 127)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    text = "".join(traceback.format_exception(raised.value))
    assert "invented" not in text
