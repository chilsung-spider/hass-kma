"""기상청(KMA) 버튼(Button) 플랫폼 구현."""

from __future__ import annotations

import logging
from typing import Any

from homeassistant.components.button import ButtonEntity
from homeassistant.config_entries import ConfigEntry, ConfigSubentry
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant
from homeassistant.helpers.device_registry import DeviceEntryType
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN, SERVICE_AWS
from .coordinator import KmaForecastCoordinator

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Zone 서브엔트리별 갱신 버튼 + 허브 단위 API 접근 재확인 버튼 추가."""
    store = hass.data[DOMAIN][entry.entry_id]
    coordinators: dict[str, KmaForecastCoordinator] = store["coordinators"]

    async_add_entities([KmaRecheckAccessButton(entry, store)])

    for subentry_id, coordinator in coordinators.items():
        if not coordinator.services:
            continue
        subentry = entry.subentries[subentry_id]
        async_add_entities(
            [KmaRefreshButton(coordinator, subentry)],
            config_subentry_id=subentry_id,
        )


class KmaRefreshButton(CoordinatorEntity[KmaForecastCoordinator], ButtonEntity):
    """기상청 수동 갱신 버튼."""

    _attr_has_entity_name = True

    def __init__(
        self, coordinator: KmaForecastCoordinator, subentry: ConfigSubentry
    ) -> None:
        """버튼 초기화."""
        super().__init__(coordinator)
        self._attr_translation_key = "refresh"
        self._attr_unique_id = f"{subentry.subentry_id}_refresh"

        zone_name = subentry.title or subentry.data.get("zone_name") or "KMA"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, subentry.subentry_id)},
            name=zone_name,
            manufacturer="Korea Meteorological Administration",
            model="KMA APIhub Forecast",
            via_device_id=coordinator.hub_device_id,
        )

    async def async_press(self) -> None:
        """켜진 서비스를 차례와 관계없이 갱신한다.

        같은 서비스는 10분에 한 번까지만 부르고, 차단·하루 한도·403 대기는 그대로
        지킨다.
        """
        _LOGGER.info("기상청 데이터를 수동으로 갱신 요청합니다.")
        self.coordinator.mark_manual_refresh()
        await self.coordinator.async_request_refresh()


class KmaRecheckAccessButton(ButtonEntity):
    """활용신청을 마친 뒤 24시간을 기다리지 않고 거부된 API를 다시 확인하는 버튼."""

    _attr_has_entity_name = True
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_translation_key = "recheck_access"
    _attr_icon = "mdi:key-change"

    def __init__(self, entry: ConfigEntry, store: dict[str, Any]) -> None:
        self._store = store
        self._attr_unique_id = f"{entry.entry_id}_recheck_access"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, entry.entry_id)},
            name="기상청 APIhub",
            manufacturer="Korea Meteorological Administration",
            model="API Hub",
            entry_type=DeviceEntryType.SERVICE,
        )

    async def async_press(self) -> None:
        """403 대기를 해제하고, 거부됐던 서비스만 다시 부른다."""
        refused = self._store["guard"].async_clear_refusals()
        if not refused:
            return
        for coordinator in (
            *self._store["coordinators"].values(),
            self._store["image_coordinator"],
            self._store["hub_coordinator"],
        ):
            if coordinator is not None and refused.intersection(coordinator.services):
                coordinator.mark_manual_refresh(refused)
                await coordinator.async_request_refresh()
        if SERVICE_AWS in refused:
            for coordinator in self._store["aws_coordinators"].values():
                await coordinator.async_request_refresh()
