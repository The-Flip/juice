"""Fault-injecting fakes for the device seam.

`PowerDevice` is a Protocol, so these are real implementations rather than
mocks: they typecheck, they run the production code paths, and they can hang or
refuse in ways a `MagicMock` can only pretend to. Nothing in this file imports
python-kasa, which is the point — the vast majority of tap's behaviour is
testable without a device library or a device.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

from tap.device import Family, OutletReading, Sweep
from tap.errors import DeviceAuthError, TransientError


async def wait_for(predicate, timeout: float = 5.0) -> None:
    """Poll `predicate` until it holds, or fail the test."""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not met in time")


class FakeDevice:
    """A PowerDevice that can be told to misbehave."""

    def __init__(
        self,
        device_id: str = "FAKE0001",
        host: str = "10.0.0.1",
        *,
        outlets: int = 2,
        model: str = "FAKE100",
        family: Family = Family.SMART,
        sweep_ms: float = 0.0,
        hang: bool = False,
        fail_with: BaseException | None = None,
        auth_error: bool = False,
        open_fail: BaseException | None = None,
        watts: int = 42_000,
        meters_fail: bool = False,
    ) -> None:
        self.device_id = device_id
        self.host = host
        self.model = model
        # Part of the `PowerDevice` protocol, so the fake carries them too --
        # a fake that is missing half the seam is a fake that hides breakage.
        self.alias = f"strip {device_id}"
        self.has_emeter = True
        self.family = family
        self.phase = ""
        self._roster = None
        self.roster_age = 0
        self.roster_fetches = 0
        # Ordering trap: `sweep()` fetches a roster when it has none, so setting
        # this before the first sweep fails the *sweep*, not the refresh. To
        # exercise a frozen roster, let one good sweep land first.
        self.roster_fail: BaseException | None = None
        self._outlets = outlets
        self._sweep_ms = sweep_ms
        self.hang = hang
        self.fail_with = fail_with
        self.auth_error = auth_error
        self.open_fail = open_fail
        self.watts = watts
        # Every metered read fails and is swallowed, which is what both real
        # adapters do rather than failing the sweep (`_read_outlet`: "one outlet
        # failing must not lose the rest of the sweep"). The sweep still
        # succeeds; the power fields are None -- unmeasured, never zero -- while
        # relay and alias keep whatever the roster last said. This is the shape
        # a strip refusing its control port actually produced in production, and
        # the reason it went unnoticed for two mornings.
        self.meters_fail = meters_fail
        # Observable behaviour, for assertions.
        self.sweeps = 0
        # True while a timed sweep is suspended between its round trips.
        self.sweeping = False
        self.opens = 0
        self.closes = 0
        self.relay_calls: list[tuple[str, bool]] = []
        self.relay_state: dict[str, bool] = {}
        self.alias_calls: list[tuple[str, str]] = []
        self.alias_state: dict[str, str] = {}
        self._labels: dict[str, str] = {}
        self.label_max: int | None = None

    async def open(self) -> None:
        self.opens += 1
        if self.open_fail is not None:
            raise self.open_fail

    async def close(self) -> None:
        self.closes += 1

    async def refresh_roster(self) -> None:
        if self.roster_fail is not None:
            raise self.roster_fail
        self.roster_fetches += 1
        self._roster = [f"{self.device_id}{i:02d}" for i in range(self._outlets)]
        self.alias_state.update(self._labels)
        self.roster_age = 0

    async def sweep(self) -> Sweep:
        if self.hang:
            await asyncio.Event().wait()  # never returns; the budget must cancel us
        if self.auth_error:
            raise DeviceAuthError("fake credentials rejected")
        if self.fail_with is not None:
            raise self.fail_with
        # Stamped before the round trips, as the real adapters do: a sweep's
        # `ts` says when its readings *started* being taken, which is what a
        # relay switch that lands mid-sweep is compared against.
        ts = datetime.now(UTC)
        # Relay state is captured from the roster before the emeter round
        # trips, as `_read_outlet` does in both adapters, so a switch that
        # lands during the sleep is not in this sweep's readings.
        relays = dict(self.relay_state)
        aliases = dict(self.alias_state)
        if self._sweep_ms:
            self.sweeping = True
            try:
                await asyncio.sleep(self._sweep_ms / 1000)
            finally:
                self.sweeping = False
        # Mirrors the real adapters: only a sweep that had to fetch a roster
        # reports a listing time, and None means "not timed". Getting this
        # wrong here hid a poller bug, because the fake is what the poller
        # tests drive.
        listing_ms = None
        if self._roster is None:
            await self.refresh_roster()  # only the first sweep pays
            listing_ms = 1.0
        self.sweeps += 1
        age = self.roster_age
        self.roster_age += 1
        return Sweep(
            device_id=self.device_id,
            ts=ts,
            device_alias=self.alias,
            has_emeter=self.has_emeter,
            outlets=[
                OutletReading(
                    child_id=f"{self.device_id}{i:02d}",
                    alias=aliases.get(f"{self.device_id}{i:02d}", f"outlet {i}"),
                    relay_on=relays.get(f"{self.device_id}{i:02d}", True),
                    power_mw=None if self.meters_fail else self.watts,
                    voltage_mv=None if self.meters_fail else 119_000,
                    current_ma=None if self.meters_fail else 350,
                    energy_wh=None if self.meters_fail else 1,
                )
                for i in range(self._outlets)
            ],
            duration_ms=self._sweep_ms,
            listing_ms=listing_ms,
            roster_age=age,
        )

    def note_relay(self, child_id: str, on: bool) -> None:
        self.relay_state[child_id] = on

    def note_alias(self, child_id: str, alias: str) -> None:
        self.alias_state[child_id] = alias

    async def set_alias(self, child_id: str, alias: str) -> None:
        self.alias_calls.append((child_id, alias))
        if self.fail_with is not None:
            raise self.fail_with
        # On the device now; the cached roster learns it from `note_alias` or the
        # next refresh, as a real adapter's does. `label_max` models a strip
        # that keeps only so much of a label.
        self._labels[child_id] = alias[: self.label_max]

    async def set_relay(self, child_id: str, on: bool) -> None:
        self.relay_calls.append((child_id, on))
        if self.fail_with is not None:
            raise self.fail_with
        self.relay_state[child_id] = on


class FakeProtocol:
    """Replays canned protocol responses, and records what was asked.

    Used to pin the exact request dicts the adapters build against payloads
    captured from real hardware.
    """

    def __init__(self, responses: dict | None = None) -> None:
        self.responses = responses or {}
        self.requests: list[dict] = []
        self.fail_with: BaseException | None = None

    async def query(self, payload: dict, retry_count: int = 3) -> dict:
        self.requests.append(payload)
        if self.fail_with is not None:
            raise self.fail_with
        key = next(iter(payload))
        if key == "control_child":
            method = payload["control_child"]["requestData"]["method"]
            key = f"control_child:{method}"
        if key not in self.responses:
            raise TransientError(f"fake protocol has no response for {key}")
        return self.responses[key]
