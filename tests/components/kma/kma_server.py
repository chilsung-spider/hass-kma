"""A stand-in for apihub.kma.go.kr that sits below KmaApiClient.

It replaces the aiohttp session, so every request the integration sends is seen and
counted here, whatever code path sent it. All values are invented.
"""

from __future__ import annotations

import asyncio
import datetime
import json
from collections import Counter
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import async_fire_time_changed

KST = datetime.timezone(datetime.timedelta(hours=9))
PNG = b"\x89PNG\r\n\x1a\ninvented"

_SERVICE_BY_PATH = {
    "getUltraSrtNcst": "ncst",
    "getUltraSrtFcst": "ultra",
    "getVilageFcst": "village_forecast",
    "fct_afs_dl.php": "land_forecast",
    "fct_afs_do.php": "marine_forecast",
    "wrn_now_data.php": "warning_now",
    "fct_shrt_reg.php": "auth",
    "nph-aws2_min": "aws",
    "rdr_cmp_file.php": "radar",
    "nph-qpf_ana_img": "precipitation_forecast",
    "getYdstSatlitImg": "dust_satellite",
    "urlNewNotiEqk.do": "earthquake",
    "typ_now.php": "typhoon",
}
_SATELLITE_BY_OBS = {
    "ir105": "satellite",
    "vi006": "satellite_visible",
    "sw038": "satellite_shortwave_ir",
    "wv069": "satellite_water_vapor",
}


@dataclass(frozen=True)
class Request:
    """One request as the server saw it."""

    service: str
    at: datetime.datetime
    params: dict[str, Any]


@dataclass
class Reply:
    """What the server answers. An exception instance is raised instead."""

    body: bytes | str = b""
    status: int = 200
    content_type: str = "text/plain"


def refused() -> Reply:
    """The answer to a service that still needs an application (활용신청)."""
    return Reply(
        json.dumps({"result": {"status": 403, "message": "활용신청이 필요한 API"}}),
        403,
        "application/json",
    )


def invalid_key() -> Reply:
    """The answer to an API key the server does not know."""
    return Reply(
        json.dumps({"result": {"status": 401, "message": "유효하지 않은 인증키"}}),
        401,
        "application/json",
    )


def typ02(items: list[dict[str, Any]], code: str = "00") -> Reply:
    """A typ02 openApi answer."""
    return Reply(
        json.dumps(
            {
                "response": {
                    "header": {"resultCode": code, "resultMsg": "NORMAL_SERVICE"},
                    "body": {"items": {"item": items}},
                }
            }
        ),
        content_type="application/json",
    )


class _Response:
    def __init__(self, server: KmaServer, url: str, params: dict[str, Any]) -> None:
        self._server = server
        self._url = url
        self._params = params

    async def __aenter__(self) -> _Response:
        reply = await self._server.answer(self._url, self._params)
        body = reply.body
        self._body = body.encode("euc-kr") if isinstance(body, str) else body
        if reply.content_type == "application/json" and isinstance(body, str):
            self._body = body.encode()
        self.status = reply.status
        self.content_type = reply.content_type
        self.content_length = len(self._body)
        self.headers: dict[str, str] = {}
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def read(self) -> bytes:
        return self._body


class KmaServer:
    """Records requests and answers them, normally or as a test tells it to."""

    def __init__(self) -> None:
        self.requests: list[Request] = []
        self.temperature = 7.5
        # Per service, or "*" for all: a reply, an exception, or a function giving one.
        self.replies: dict[str, Any] = {}
        # While set, answers are held back until the event is set.
        self.gate: asyncio.Event | None = None

    # -- the aiohttp session interface the client uses --

    def get(
        self, url: str, *, params: dict[str, Any] | None = None, **_kwargs: Any
    ) -> _Response:
        return _Response(self, url, dict(params or {}))

    async def answer(self, url: str, params: dict[str, Any]) -> Reply:
        path = url.rsplit("/", 1)[-1]
        if path == "nph-gk2a_img":
            service = _SATELLITE_BY_OBS[params["obs"]]
        else:
            service = _SERVICE_BY_PATH.get(path, path)
        now = datetime.datetime.now(KST)
        self.requests.append(Request(service, now, params))
        if self.gate is not None:
            await self.gate.wait()
        reply = self.replies.get(service, self.replies.get("*"))
        if callable(reply) and not isinstance(reply, type):
            reply = reply(Request(service, now, params))
        if isinstance(reply, type) and issubclass(reply, Exception):
            # Real aiohttp errors carry the full URL, key included.
            raise reply(f"Cannot connect to {url}?{urlencode(params)}")
        return reply if reply is not None else self.normal(service, now, params)

    # -- normal answers --

    def normal(
        self, service: str, now: datetime.datetime, params: dict[str, Any]
    ) -> Reply:
        if service == "ncst":
            values = {
                "T1H": self.temperature,
                "RN1": 0,
                "REH": 41,
                "PTY": 0,
                "WSD": 1.2,
                "VEC": 90,
            }
            return typ02([{"category": k, "obsrValue": v} for k, v in values.items()])
        if service == "ultra":
            return typ02(_forecast_items(now, 1, 6, {"T1H": 8, "SKY": "1", "PTY": "0"}))
        if service == "village_forecast":
            issued = datetime.datetime.strptime(
                params["base_date"] + params["base_time"], "%Y%m%d%H%M"
            )
            values = {"TMP": -3, "SKY": "3", "PTY": "0", "POP": 30, "REH": 55}
            values |= {"WSD": 2, "VEC": 10, "PCP": "강수없음", "SNO": "적설없음"}
            return typ02(_forecast_items(issued, 1, 72, values))
        if service == "land_forecast":
            day = now + datetime.timedelta(days=1)
            return Reply(
                f"11B10101 {now:%Y%m%d}0500 {day:%Y%m%d}0000 A01 1 109 2 x x N 1 NE "
                '-2 10 DB01 0 "맑음"\n'
            )
        if service == "earthquake":
            return Reply(b"<alert></alert>", content_type="text/xml")
        if service == "dust_satellite":
            return typ02([], code="03")
        if service == "aws":
            return Reply("# 자료 없음\n")
        if service in ("radar", "precipitation_forecast") or "satellite" in service:
            return Reply(PNG, content_type="image/png")
        if service.startswith("get"):
            return typ02([], code="03")
        return Reply("# 자료 없음\n")

    # -- what was seen --

    def counts(self, since: int = 0) -> Counter[str]:
        """Number of requests per service, from the given request on."""
        return Counter(request.service for request in self.requests[since:])

    def times(self, service: str) -> list[datetime.datetime]:
        return [r.at for r in self.requests if r.service == service]


def _forecast_items(
    base: datetime.datetime, first: int, last: int, values: dict[str, Any]
) -> list[dict[str, Any]]:
    hour = base.replace(minute=0, second=0, microsecond=0)
    items = []
    for ahead in range(first, last + 1):
        at = hour + datetime.timedelta(hours=ahead)
        items += [
            {
                "fcstDate": f"{at:%Y%m%d}",
                "fcstTime": f"{at:%H%M}",
                "category": category,
                "fcstValue": value,
            }
            for category, value in values.items()
        ]
    return items


class Clock:
    """Moves simulated time forward and lets everything that falls due run."""

    def __init__(self, hass: HomeAssistant, freezer: Any) -> None:
        self._hass = hass
        self._freezer = freezer

    async def settle(self) -> None:
        await self._hass.async_block_till_done(wait_background_tasks=True)

    async def to(self, moment: datetime.datetime, *, step: int = 60) -> None:
        """Advance to a moment in steps of the given number of seconds."""
        now = dt_util.utcnow()
        while now < moment:
            now = min(now + datetime.timedelta(seconds=step), moment)
            self._freezer.move_to(now)
            async_fire_time_changed(self._hass, now)
            await self.settle()

    async def forward(self, *, step: int = 60, **delta: float) -> None:
        await self.to(dt_util.utcnow() + datetime.timedelta(**delta), step=step)


TIMEOUT = asyncio.TimeoutError
CONNECT_ERROR = aiohttp.ClientConnectionError
