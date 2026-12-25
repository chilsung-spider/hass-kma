# Troubleshooting Guide

This guide covers common issues and resolutions when using the Korea Meteorological Administration (KMA) integration (`hass-kma`).

## Common Issues

### 1. "Invalid Auth Key" Error During Setup

- Ensure you have registered on the [KMA APIhub](https://apihub.kma.go.kr/) portal.
- Verify that your API key is correctly copied without extra whitespace.
- Some endpoints require separate API activation on APIhub before they return data.

### 2. "API Activation Required" Diagnostic Sensor is Off

- Check `binary_sensor.kma_activation_*` diagnostic entities.
- If a specific service (e.g. UV index, radar, PM10) shows `off` (unregistered), log in to [KMA APIhub](https://apihub.kma.go.kr/) and request access for that specific API package.
- The integration does not call a refused service again for 24 hours. Once your application is approved, press **Recheck API access** on the KMA APIhub device to try at once.

### 3. Missing Pollen / Seasonal Indices

- Certain health indices (such as Oak pollen, Pine pollen, Weed pollen) are seasonal services provided only during designated calendar months:
  - Oak & Pine pollen: March through June.
  - Weed pollen: August through October.
- Outside of these active service months, the corresponding sensors will report `unavailable` or `unknown`.

### 4. Rate Limiting and Error Counts

- Check **Connection status** on the KMA APIhub device:
  - `blocked`: KMA could not be reached 3 times in a row, or answered that there were too many requests. All calls are paused. The `next_attempt` attribute shows when the integration will try again. Restarting Home Assistant does not shorten the wait.
  - `daily_limit`: The daily call limit is used up. Calls resume at midnight Korean time. **Calls today** shows which services used them.
  - `auth_error`: KMA rejected the API key. Enter a valid key when Home Assistant asks for it.
- To make fewer calls, turn off services you do not need or raise the minimum interval in **Settings → Devices & Services → KMA APIhub → Configure**.

### 5. Entities Are Missing or "No Longer Provided" After Upgrading from 2.2.1

- Only five services are on by default. Turn on the others you use under **Configure**. Their entities return with the same entity IDs and history.
