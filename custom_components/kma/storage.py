"""마지막으로 받은 자료를 Home Assistant Store에 담기 위한 변환."""

from __future__ import annotations

import base64
import dataclasses
from typing import Any

from .api import (
    AirStagnationForecast,
    EarthquakeNotice,
    ImageBinary,
    ImpactForecast,
    LandForecast,
    MarineForecast,
    Pm10HourlyStats,
    Pm10Observation,
    PollenRiskForecast,
    RadarPrecipitation,
    SfcObservation,
    SnowObservation,
    StationBulletin,
    TyphoonInfo,
    UltraFcst,
    UltraNcst,
    UVIndexForecast,
    VillageForecast,
)

_TYPE = "__type__"
_BYTES = "__bytes__"
_TYPES: dict[str, type] = {
    cls.__name__: cls
    for cls in (
        AirStagnationForecast,
        EarthquakeNotice,
        ImageBinary,
        ImpactForecast,
        LandForecast,
        MarineForecast,
        Pm10HourlyStats,
        Pm10Observation,
        PollenRiskForecast,
        RadarPrecipitation,
        SfcObservation,
        SnowObservation,
        StationBulletin,
        TyphoonInfo,
        UltraFcst,
        UltraNcst,
        UVIndexForecast,
        VillageForecast,
    )
}


def encode(value: Any) -> Any:
    """값을 JSON으로 저장할 수 있는 형태로 바꾼다. 모르는 형식이면 TypeError."""
    if value is None or isinstance(value, str | int | float):
        return value
    if isinstance(value, bytes):
        return {_BYTES: base64.b64encode(value).decode("ascii")}
    if isinstance(value, list | tuple):
        return [encode(item) for item in value]
    if isinstance(value, dict):
        return {str(key): encode(item) for key, item in value.items()}
    name = type(value).__name__
    if _TYPES.get(name) is type(value):
        return {
            _TYPE: name,
            **{
                field.name: encode(getattr(value, field.name))
                for field in dataclasses.fields(value)
            },
        }
    raise TypeError(f"저장할 수 없는 형식: {name}")


def decode(value: Any) -> Any:
    """encode()의 역변환. 저장 형식이 맞지 않으면 예외가 난다."""
    if isinstance(value, list):
        return [decode(item) for item in value]
    if not isinstance(value, dict):
        return value
    if _BYTES in value:
        return base64.b64decode(value[_BYTES])
    fields = {key: decode(item) for key, item in value.items() if key != _TYPE}
    if _TYPE in value:
        return _TYPES[value[_TYPE]](**fields)
    return fields
