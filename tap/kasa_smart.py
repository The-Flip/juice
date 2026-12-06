"""SMART / KLAP devices — the Tapo P316M and its relatives.

The whole reason this adapter exists rather than using `python-kasa`'s device
objects: a full `Device.update()` on a P316M costs **812 ms** because it
refreshes every module on the parent and all six children. tap wants four
integers per outlet, and the raw calls give them in a fraction of that:

    get_child_device_list                        76 ms   relay state + aliases
    control_child -> get_emeter_data       6 x   14 ms   the actual measurements
                                          ------------
                                                160 ms   per six-outlet strip

`get_energy_usage` (67 ms) returns cumulative counters we do not need;
`get_emeter_data` is the cheap one. The six children are read one at a time
because **the firmware rejects `control_child` nested inside a
`multipleRequest`** — every sub-request comes back `error_code: -1001` — and
because `SmartProtocol` serialises on its own lock regardless.

Relay state comes from `device_on` in the child list rather than being inferred
from `power_mw > 0`. Those are different questions: a machine in attract mode
draws power with the relay on, and a relay can be on with nothing plugged in.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import time
from datetime import UTC, datetime
from typing import Any

from tap.config import Credentials
from tap.device import Family, OutletReading, Sweep
from tap.errors import DeviceAuthError, TransientError
from tap.kasa_common import NO_RETRY, connect, decode_alias, translate

log = logging.getLogger(__name__)


class SmartPowerDevice:
    """A KLAP/AES device, polled through raw protocol calls."""

    family = Family.SMART

    def __init__(
        self, host: str, *, credentials: Credentials | None = None, device_id: str = ""
    ) -> None:
        self.host = host
        self.device_id = device_id
        self.model = ""
        self.alias = ""
        self.phase = ""
        self._roster: list[dict] | None = None
        self.roster_age = 0
        # Stated rather than omitted: every SMART device tap supports meters, and
        # a silent default would leave the reason unrecorded.
        self.has_emeter = True
        self._credentials = credentials
        self._device: Any = None
        self._proto: Any = None

    async def open(self) -> None:
        await self.close()
        # A reconnect must not serve relay state from before the outage. Not
        # reachable through DevicePoller today, which builds a fresh device on
        # every connect, but `open()` promises it is safe to call again.
        self._roster = None
        self.roster_age = 0
        device = await connect(self.host, family=Family.SMART, credentials=self._credentials)
        self._device = device
        self._proto = device.protocol
        try:
            info = (await self._query({"get_device_info": None}))["get_device_info"]
        except BaseException as e:
            raise translate(e) from e
        self.device_id = info.get("device_id", "") or self.device_id
        self.model = info.get("model", "") or device.model or ""
        # SMART firmware base64-encodes `nickname`; `decode_alias` is only ever
        # right for this family, never for IOT's plaintext alias.
        self.alias = decode_alias(info.get("nickname"))
        if not self.device_id:
            raise TransientError(f"{self.host}: device reported no device_id")

    async def close(self) -> None:
        device, self._device, self._proto = self._device, None, None
        if device is not None:
            try:
                await device.disconnect()
            except Exception as e:  # noqa: BLE001 — closing must never raise
                log.debug("%s: disconnect failed: %s", self.host, e)

    async def _query(self, payload: dict) -> dict:
        if self._proto is None:
            raise TransientError(f"{self.host}: not connected")
        return await self._proto.query(payload, retry_count=NO_RETRY)

    async def _child_query(self, child_id: str, method: str, params=None) -> dict:
        """One `control_child` round trip, unwrapped."""
        response = await self._query(
            {
                "control_child": {
                    "device_id": child_id,
                    "requestData": {"method": method, "params": params},
                }
            }
        )
        data = response.get("control_child", {}).get("responseData", {})
        code = data.get("error_code", 0)
        if code:
            raise TransientError(f"{self.host}/{child_id}: {method} returned error_code {code}")
        return data.get("result") or {}

    async def sweep(self) -> Sweep:
        started = time.perf_counter()
        # One timestamp for the whole device: the outlets are read ~14ms apart
        # but they are one observation of one strip.
        ts = datetime.now(UTC)
        try:
            # Left set on the way out of a failure, deliberately: the budget
            # cancels this coroutine from outside, so this attribute is the
            # only record of which round trip was in flight when it did.
            listing_ms: float | None = None
            if self._roster is None:
                # Only the very first sweep pays for this; after that the
                # poller refreshes it in the idle time between sweeps.
                listing_start = time.perf_counter()
                await self.refresh_roster()
                listing_ms = (time.perf_counter() - listing_start) * 1000
            children = self._roster
            if children is None:  # refresh_roster either sets it or raises
                raise TransientError(f"{self.host}: no outlet roster after refresh")
            outlets = []
            emeter_total = 0.0
            emeter_max = 0.0
            for i, child in enumerate(children, 1):
                self.phase = f"emeter[{i}/{len(children)}]"
                outlet_start = time.perf_counter()
                outlets.append(await self._read_outlet(child))
                took = (time.perf_counter() - outlet_start) * 1000
                emeter_total += took
                emeter_max = max(emeter_max, took)
        except BaseException as e:
            raise translate(e) from e
        self.phase = ""
        age = self.roster_age
        self.roster_age += 1
        return Sweep(
            device_id=self.device_id,
            ts=ts,
            outlets=outlets,
            device_alias=self.alias,
            has_emeter=self.has_emeter,
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
            # None, not 0.0: a sweep that did not fetch a roster did not time
            # one, and zeros would drag the listing percentile to the floor.
            listing_ms=None if listing_ms is None else round(listing_ms, 2),
            # None, not 0.0, when there was nothing to read: the field means
            # "not timed", and a device with no outlets has no outlet time.
            emeter_total_ms=round(emeter_total, 2) if outlets else None,
            emeter_max_ms=round(emeter_max, 2) if outlets else None,
            roster_age=age,
        )

    def note_relay(self, child_id: str, on: bool) -> None:
        """Patch the cached roster after we switch an outlet ourselves."""
        for child in self._roster or ():
            if child.get("device_id", "") == child_id:
                child["device_on"] = on
                break

    def note_alias(self, child_id: str, alias: str) -> None:
        """Patch the cached roster after we relabel an outlet ourselves."""
        for child in self._roster or ():
            if child.get("device_id", "") == child_id:
                child["nickname"] = _encode_alias(alias)
                break
        if not child_id:
            self.alias = alias

    async def refresh_roster(self) -> None:
        """Re-read the outlet roster. Off the sweep's critical path."""
        # Left set on the way out of a failure, exactly as in `sweep`: this
        # attribute is the only record of which round trip was in flight.
        self.phase = "get_child_device_list"
        try:
            self._roster = await self._child_list()
        except BaseException as e:
            raise translate(e) from e
        self.phase = ""
        self.roster_age = 0

    async def _child_list(self) -> list[dict]:
        """The children, or a synthetic single child for a one-outlet device."""
        response = await self._query({"get_child_device_list": None})
        listing = response.get("get_child_device_list") or {}
        children = listing.get("child_device_list")
        if children is not None:
            if not children:
                # An empty list is a firmware hiccup on a strip, not a
                # single-outlet device. Treating it as one invents a phantom
                # plug keyed (device_id, "") and reports the whole strip as
                # relay-off, which downstream reads as a real state change.
                raise TransientError(f"{self.host}: child device list came back empty")
            expected = listing.get("sum")
            if isinstance(expected, int) and expected != len(children):
                raise TransientError(
                    f"{self.host}: child list returned {len(children)} of {expected} outlets"
                )
            return children
        # A genuine single-outlet SMART plug has no child list at all; present
        # it as one outlet with an empty child_id, matching how plugs are keyed.
        info = (await self._query({"get_device_info": None}))["get_device_info"]
        return [dict(info, device_id="")]

    async def _read_outlet(self, child: dict) -> OutletReading:
        child_id = child.get("device_id", "")
        # SMART firmware always base64-encodes `nickname`, so the family
        # decides the decoding rather than the string's shape.
        alias = decode_alias(child.get("nickname"))
        relay_on = bool(child.get("device_on", False))
        overcurrent = child.get("overcurrent_status", "normal") != "normal"
        protection = child.get("power_protection_status", "normal") != "normal"
        try:
            if child_id:
                emeter = await self._child_query(child_id, "get_emeter_data")
            else:
                emeter = (await self._query({"get_emeter_data": None})).get("get_emeter_data") or {}
        except asyncio.CancelledError, KeyboardInterrupt, SystemExit:
            # Cancellation is not a device failure. Swallowing it here would
            # make the sweep budget a lie -- the timeout would fire, this
            # handler would return a partial reading, and the loop would carry
            # on to the next outlet -- and would hang stop() forever.
            raise
        except Exception as e:
            failure = translate(e)
            # A rejected credential is about the device, not this outlet, and
            # must reach the poller so it can park rather than retry at 1 Hz.
            if isinstance(failure, DeviceAuthError):
                raise failure from e
            # Anything else: one outlet failing must not lose the rest of the
            # sweep. Power fields stay None — unmeasured, not zero.
            log.debug("%s/%s: emeter read failed: %s", self.host, child_id, failure)
            return OutletReading(
                child_id=child_id,
                alias=alias,
                relay_on=relay_on,
                overcurrent=overcurrent,
                protection_tripped=protection,
            )
        return OutletReading(
            child_id=child_id,
            alias=alias,
            relay_on=relay_on,
            power_mw=emeter.get("power_mw"),
            voltage_mv=emeter.get("voltage_mv"),
            current_ma=emeter.get("current_ma"),
            energy_wh=emeter.get("energy_wh"),
            overcurrent=overcurrent,
            protection_tripped=protection,
        )

    async def set_relay(self, child_id: str, on: bool) -> None:
        try:
            if child_id:
                await self._child_query(child_id, "set_device_info", {"device_on": on})
            else:
                await self._query({"set_device_info": {"device_on": on}})
        except BaseException as e:
            raise translate(e) from e

    async def set_alias(self, child_id: str, alias: str) -> None:
        params = {"nickname": _encode_alias(alias)}
        try:
            if child_id:
                await self._child_query(child_id, "set_device_info", params)
            else:
                await self._query({"set_device_info": params})
        except BaseException as e:
            raise translate(e) from e


def _encode_alias(alias: str) -> str:
    """SMART firmware keeps `nickname` base64-encoded: `decode_alias` undone."""
    return base64.b64encode(alias.encode()).decode()
