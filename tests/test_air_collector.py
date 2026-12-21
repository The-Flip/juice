"""Tests for juice.air_collector — the Qingping cloud API wrapper."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
from aioresponses import aioresponses

from juice.air_collector import (
    OAUTH_URL,
    AirReading,
    AirSensor,
    _parse_online,
    _reading_ts,
    connect,
)
from juice.store import Store

# aioresponses matches the full URL incl. query; both endpoints carry a
# per-request `timestamp`, so match them by pattern.
_DEVICES_RE = re.compile(r"^https://apis\.cleargrass\.com/v1/apis/devices\?.*$")
_DATA_RE = re.compile(r"^https://apis\.cleargrass\.com/v1/apis/devices/data\?.*$")

FAKE_TOKEN = "fake-access-token"
MAC = "582D34AABBCC"


def _token_response(token: str = FAKE_TOKEN, expires_in: int = 7200) -> dict:
    return {"access_token": token, "expires_in": expires_in, "token_type": "bearer"}


def _metric(value: float) -> dict:
    return {"value": value}


def _device(
    mac: str = MAC,
    name: str = "Main Floor",
    status: object = 1,
    *,
    ts: int = 1_700_000_000,
    full: bool = True,
) -> dict:
    data: dict = {"timestamp": _metric(ts), "temperature": _metric(22.5), "humidity": _metric(45)}
    if full:
        data.update(
            {
                "co2": _metric(620),
                "pm25": _metric(8),
                "pm10": _metric(12),
                "tvoc": _metric(130),
                "battery": _metric(88),
            }
        )
    return {"info": {"mac": mac, "name": name, "status": status}, "data": data}


def _devices_response(*devices: dict) -> dict:
    return {"total": len(devices), "devices": list(devices)}


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (1, True),
        (0, False),
        (True, True),
        (False, False),
        ("online", True),
        ("offline", False),
        (None, True),  # absent status -> assume online
        ({"offline": False}, True),
        ({"offline": True}, False),
    ],
)
def test_parse_online(status: object, expected: bool) -> None:
    assert _parse_online(status) is expected


def test_reading_ts_from_unix() -> None:
    ts = _reading_ts({"timestamp": {"value": 1_700_000_000}})
    assert ts.year == 2023
    assert ts.tzinfo is not None


def test_reading_ts_falls_back_to_now_when_missing() -> None:
    ts = _reading_ts({})  # no timestamp key
    assert ts.tzinfo is not None


# ---------------------------------------------------------------------------
# AirAccount.devices()
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_devices_parses_sensor_and_reading() -> None:
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        async with connect("app-key", "app-secret") as account:
            pairs = await account.devices()

    assert len(pairs) == 1
    sensor, reading = pairs[0]
    assert sensor == AirSensor(mac=MAC, name="Main Floor", online=True)
    assert reading.mac == MAC
    assert reading.temperature == 22.5
    assert reading.humidity == 45.0
    assert reading.co2 == 620.0
    assert reading.pm25 == 8.0
    assert reading.pm10 == 12.0
    assert reading.tvoc == 130.0
    assert reading.battery == 88.0
    assert reading.ts.year == 2023


@pytest.mark.asyncio
async def test_devices_missing_metrics_become_none() -> None:
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DEVICES_RE, payload=_devices_response(_device(full=False)))
        async with connect("k", "s") as account:
            pairs = await account.devices()

    _, reading = pairs[0]
    assert reading.temperature == 22.5
    assert reading.co2 is None
    assert reading.pm25 is None
    assert reading.battery is None
    assert reading.noise is None


@pytest.mark.asyncio
async def test_devices_marks_offline_sensor() -> None:
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DEVICES_RE, payload=_devices_response(_device(status=0)))
        async with connect("k", "s") as account:
            pairs = await account.devices()

    sensor, _ = pairs[0]
    assert sensor.online is False


@pytest.mark.asyncio
async def test_token_is_cached_across_calls() -> None:
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())  # registered ONCE
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        async with connect("k", "s") as account:
            await account.devices()
            await account.devices()
            # Only one token request was registered; a second would 500 if hit.
            assert account._token == FAKE_TOKEN


@pytest.mark.asyncio
async def test_token_refreshes_when_expired() -> None:
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response(token="first"))
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        m.post(OAUTH_URL, payload=_token_response(token="second"))
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        async with connect("k", "s") as account:
            await account.devices()
            assert account._token == "first"
            account._expire_token_now()  # simulate the ~2h TTL elapsing
            await account.devices()
            assert account._token == "second"


@pytest.mark.asyncio
async def test_get_refreshes_token_on_401_then_succeeds() -> None:
    # A 401 drops the cached token; call_with_retry's next attempt mints a fresh
    # one and the request succeeds.
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response(token="t1"))
        m.get(_DEVICES_RE, status=401)
        m.post(OAUTH_URL, payload=_token_response(token="t2"))
        m.get(_DEVICES_RE, payload=_devices_response(_device()))
        async with connect("k", "s") as account:
            pairs = await account.devices()
    assert len(pairs) == 1
    assert account._token == "t2"


@pytest.mark.asyncio
async def test_get_raises_on_persistent_server_error() -> None:
    # A non-2xx surfaces as a ClientResponseError (not silently parsed) and is
    # bounded by max_attempts rather than retrying forever.
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DEVICES_RE, status=500, repeat=True)
        async with connect("k", "s") as account:
            with pytest.raises(aiohttp.ClientResponseError):
                await account.devices()


@pytest.mark.asyncio
async def test_history_parses_series() -> None:
    history_payload = {
        "total": 2,
        "data": [
            {"timestamp": _metric(1_700_000_000), "co2": _metric(600)},
            {"timestamp": _metric(1_700_000_900), "co2": _metric(640)},
        ],
    }
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DATA_RE, payload=history_payload)
        async with connect("k", "s") as account:
            rows = await account.history(MAC, 1_700_000_000, 1_700_001_000)

    assert len(rows) == 2
    assert all(isinstance(r, AirReading) for r in rows)
    assert rows[0].co2 == 600.0
    assert rows[1].co2 == 640.0


@pytest.mark.asyncio
async def test_history_paginates_until_short_page() -> None:
    # A full page (== limit) triggers a follow-up fetch; a short page ends it.
    page1 = {
        "data": [
            {"timestamp": _metric(1000), "co2": _metric(1)},
            {"timestamp": _metric(2000), "co2": _metric(2)},
        ]
    }
    page2 = {"data": [{"timestamp": _metric(3000), "co2": _metric(3)}]}
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        m.get(_DATA_RE, payload=page1)
        m.get(_DATA_RE, payload=page2)
        async with connect("k", "s") as account:
            rows = await account.history(MAC, 1000, 100_000, limit=2)

    assert [r.co2 for r in rows] == [1.0, 2.0, 3.0]


async def test_history_pages_past_a_short_page_while_total_says_more() -> None:
    # Qingping returns pages short of `limit` mid-stream (198 of 200 seen in
    # December 2026, with `total` 2723 still to come), and repeats the reading
    # at the cursor. `total` — the rows left in the window — says when it's done.
    def row(ts: int) -> dict:
        return {"timestamp": _metric(ts), "co2": _metric(ts / 1000)}

    pages = [
        {"total": 6, "data": [row(1000), row(2000)]},  # short of limit=3
        {"total": 5, "data": [row(2000), row(3000), row(4000)]},
        {"total": 3, "data": [row(4000), row(5000), row(6000)]},
        {"total": 1, "data": [row(6000)]},
    ]
    with aioresponses() as m:
        m.post(OAUTH_URL, payload=_token_response())
        for page in pages:
            m.get(_DATA_RE, payload=page)
        async with connect("k", "s") as account:
            rows = await account.history(MAC, 1000, 100_000, limit=3)

    assert sorted({r.co2 for r in rows}) == [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]


class TestAirPollOnce:
    @pytest.mark.asyncio
    async def test_persists_sensors_and_readings(self) -> None:
        from juice.air_collector import AirReading, AirSensor, air_poll_once

        ts = datetime(2026, 6, 20, 12, 0, 0, tzinfo=UTC)
        reading = AirReading(
            mac="MAC1",
            ts=ts,
            temperature=22.5,
            humidity=45.0,
            co2=620.0,
            pm25=8.0,
            pm10=12.0,
            tvoc=130.0,
            noise=None,
            battery=88.0,
        )
        air_account = MagicMock()
        air_account.devices = AsyncMock(
            return_value=[(AirSensor(mac="MAC1", name="Main Floor", online=True), reading)]
        )

        with Store(":memory:") as store:
            count = await air_poll_once(air_account, store, ts)
            assert count == 1
            sensors = store.list_air_sensors()
            assert sensors[0]["mac"] == "MAC1"
            assert sensors[0]["name"] == "Main Floor"
            latest = store.air_latest()
            assert latest["MAC1"]["co2"] == 620.0

    @pytest.mark.asyncio
    async def test_no_sensors_is_a_noop(self) -> None:
        from juice.air_collector import air_poll_once

        air_account = MagicMock()
        air_account.devices = AsyncMock(return_value=[])
        with Store(":memory:") as store:
            count = await air_poll_once(air_account, store, datetime.now(UTC))
            assert count == 0
            assert store.list_air_sensors() == []


class TestAirBackfill:
    @pytest.mark.asyncio
    async def test_inserts_history(self) -> None:
        from juice.air_collector import AirReading, AirSensor, air_backfill

        t = datetime(2026, 6, 20, 12, 0, 0, tzinfo=UTC)
        hist = [
            AirReading(mac="MAC1", ts=t, co2=600.0),
            AirReading(mac="MAC1", ts=t + timedelta(minutes=15), co2=620.0),
        ]
        acct = MagicMock()
        acct.history = AsyncMock(return_value=hist)
        with Store(":memory:") as store:
            n = await air_backfill(
                acct, store, [AirSensor("MAC1", "Main", True)], datetime(2026, 6, 21, tzinfo=UTC)
            )
            assert n == 2
            assert store.air_latest()["MAC1"]["co2"] == 620.0

    @pytest.mark.asyncio
    async def test_fetches_the_whole_lookback_window(self) -> None:
        from juice.air_collector import AirSensor, air_backfill

        acct = MagicMock()
        acct.history = AsyncMock(return_value=[])
        now = datetime(2026, 6, 21, 0, 0, 0, tzinfo=UTC)
        with Store(":memory:") as store:
            await air_backfill(acct, store, [AirSensor("MAC1", "Main", True)], now, days=30)
        _mac, start_unix, end_unix = acct.history.call_args.args[:3]
        assert end_unix == int(now.timestamp())
        assert start_unix == end_unix - 30 * 86_400

    @pytest.mark.asyncio
    async def test_window_ignores_the_newest_stored_reading(self) -> None:
        # Monitors upload what they measured offline when they reconnect, and
        # the poll stores the reconnected monitor's current reading first.
        # Starting after the newest stored reading skipped every outage.
        from juice.air_collector import AIR_BACKFILL_LOOKBACK_DAYS, AirSensor, air_backfill

        now = datetime(2026, 6, 21, 0, 0, 0, tzinfo=UTC)
        acct = MagicMock()
        acct.history = AsyncMock(return_value=[])
        with Store(":memory:") as store:
            store.insert_air_readings([_row(now - timedelta(minutes=5))])
            await air_backfill(acct, store, [AirSensor("MAC1", "Main", True)], now)
        _mac, start_unix, _end = acct.history.call_args.args[:3]
        assert start_unix == int(now.timestamp()) - AIR_BACKFILL_LOOKBACK_DAYS * 86_400

    @pytest.mark.asyncio
    async def test_fills_a_hole_before_the_newest_reading_and_counts_only_new(self) -> None:
        from juice.air_collector import AirSensor, air_backfill

        now = datetime(2026, 6, 21, 0, 0, 0, tzinfo=UTC)
        before, hole, after = (now - timedelta(days=d) for d in (3, 2, 1))
        acct = MagicMock()
        acct.history = AsyncMock(
            return_value=[AirReading(mac="MAC1", ts=t, co2=500.0) for t in (before, hole, after)]
        )
        with Store(":memory:") as store:
            store.insert_air_readings([_row(before), _row(after)])
            n = await air_backfill(acct, store, [AirSensor("MAC1", "Main", True)], now)
            assert n == 1
            stored = [r["ts"] for r in store.air_history("MAC1", before, now)]
            assert hole.replace(tzinfo=None) in stored

    @pytest.mark.asyncio
    async def test_one_sensor_failure_does_not_abort_others(self) -> None:
        from juice.air_collector import AirReading, AirSensor, air_backfill

        t = datetime(2026, 6, 20, 12, 0, 0, tzinfo=UTC)

        async def _history(mac, *_args, **_kw):
            if mac == "BAD":
                raise RuntimeError("boom")
            return [AirReading(mac="GOOD", ts=t, co2=500.0)]

        acct = MagicMock()
        acct.history = AsyncMock(side_effect=_history)
        with Store(":memory:") as store:
            n = await air_backfill(
                acct,
                store,
                [AirSensor("BAD", "Bad", True), AirSensor("GOOD", "Good", True)],
                datetime(2026, 6, 21, tzinfo=UTC),
            )
            assert n == 1
            assert "GOOD" in store.air_latest()


def _row(ts: datetime, mac: str = "MAC1") -> tuple:
    # (ts, mac, temperature, humidity, co2, pm25, pm10, tvoc, noise, battery)
    return (ts, mac, 22.0, 44.0, 600.0, 7.0, 10.0, None, None, 100.0)


def _messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == "juice.air_collector"]


class TestAirLogging:
    """The lines an investigation of missing air data reads, in prod's logs."""

    NOW = datetime(2026, 12, 21, 12, 0, 0, tzinfo=UTC)

    def _acct(self, *pairs: tuple[AirSensor, AirReading]) -> MagicMock:
        acct = MagicMock()
        acct.devices = AsyncMock(return_value=list(pairs))
        return acct

    def _pair(self, online: bool, age: timedelta) -> tuple[AirSensor, AirReading]:
        return (
            AirSensor(mac="MAC1", name="Front", online=online),
            AirReading(mac="MAC1", ts=self.NOW - age, co2=600.0),
        )

    @pytest.mark.asyncio
    async def test_first_poll_names_the_sensor(self, caplog: pytest.LogCaptureFixture) -> None:
        from juice.air_collector import air_poll_once

        with Store(":memory:") as store, caplog.at_level(logging.INFO, "juice.air_collector"):
            await air_poll_once(self._acct(self._pair(True, timedelta(minutes=5))), store, self.NOW)
        assert _messages(caplog) == ["Air sensor Front (MAC1) first seen, online"]

    @pytest.mark.asyncio
    async def test_going_offline_and_back(self, caplog: pytest.LogCaptureFixture) -> None:
        from juice.air_collector import air_poll_once

        with Store(":memory:") as store:
            last = self.NOW - timedelta(hours=41, minutes=12)
            store.ensure_air_sensor("MAC1", "Front", True, last)
            store.insert_air_readings([_row(last)])
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                offline = self._pair(False, timedelta(hours=41, minutes=12))
                await air_poll_once(self._acct(offline), store, self.NOW)
                await air_poll_once(self._acct(offline), store, self.NOW)  # no change
                back = self._pair(True, timedelta(minutes=2))
                await air_poll_once(self._acct(back), store, self.NOW)
        assert _messages(caplog) == [
            "Air sensor Front (MAC1) went offline; last reading 2026-12-19 18:48Z",
            "Air sensor Front (MAC1) back online after 41.2 h without a reading;"
            " last reading 2026-12-21 11:58Z",
        ]

    @pytest.mark.asyncio
    async def test_a_restart_with_no_change_logs_nothing(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from juice.air_collector import air_poll_once

        with Store(":memory:") as store:
            store.ensure_air_sensor("MAC1", "Front", False, self.NOW)
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                pair = self._pair(False, timedelta(hours=40))
                await air_poll_once(self._acct(pair), store, self.NOW, stale=set())
        assert _messages(caplog) == []

    @pytest.mark.asyncio
    async def test_stale_while_online_warns_once_then_recovers(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from juice.air_collector import air_poll_once

        stale: set[str] = set()
        with Store(":memory:") as store:
            store.ensure_air_sensor("MAC1", "Front", True, self.NOW)
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                frozen = self._acct(self._pair(True, timedelta(minutes=50)))
                await air_poll_once(frozen, store, self.NOW, stale=stale)
                await air_poll_once(frozen, store, self.NOW, stale=stale)
                fresh = self._acct(self._pair(True, timedelta(minutes=3)))
                await air_poll_once(fresh, store, self.NOW, stale=stale)
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert [r.getMessage() for r in warnings] == [
            "Air sensor Front (MAC1) is online but its newest reading is 50 min old"
            " (2026-12-21 11:10Z)"
        ]
        assert _messages(caplog)[-1] == (
            "Air sensor Front (MAC1) reporting again; newest reading 2026-12-21 11:57Z"
        )
        assert stale == set()

    @pytest.mark.asyncio
    async def test_an_offline_sensor_is_not_also_stale(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from juice.air_collector import air_poll_once

        with Store(":memory:") as store:
            store.ensure_air_sensor("MAC1", "Front", False, self.NOW)
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                pair = self._pair(False, timedelta(hours=3))
                await air_poll_once(self._acct(pair), store, self.NOW, stale=set())
        assert _messages(caplog) == []

    @pytest.mark.asyncio
    async def test_backfill_names_what_it_recovered(self, caplog: pytest.LogCaptureFixture) -> None:
        from juice.air_collector import air_backfill

        t0 = datetime(2026, 12, 11, 20, 0, 0, tzinfo=UTC)
        fetched = [AirReading(mac="MAC1", ts=t0 + timedelta(minutes=15 * i)) for i in range(4)]
        acct = MagicMock()
        acct.history = AsyncMock(return_value=fetched)
        with Store(":memory:") as store:
            store.insert_air_readings([_row(fetched[0].ts), _row(fetched[3].ts)])
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                await air_backfill(acct, store, [AirSensor("MAC1", "Front", True)], self.NOW)
                await air_backfill(acct, store, [AirSensor("MAC1", "Front", True)], self.NOW)
        assert _messages(caplog) == [
            "Air backfill: Front (MAC1) 2 new readings 2026-12-11 20:15Z → 2026-12-11 20:30Z"
            " (fetched 4 over 14 d)"
        ]

    @pytest.mark.asyncio
    async def test_backfill_failure_names_the_status(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        from juice.air_collector import air_backfill

        acct = MagicMock()
        acct.history = AsyncMock(
            side_effect=aiohttp.ClientResponseError(MagicMock(), (), status=429, message="slow")
        )
        with Store(":memory:") as store, caplog.at_level(logging.INFO, "juice.air_collector"):
            await air_backfill(acct, store, [AirSensor("MAC1", "Front", True)], self.NOW)
        assert _messages(caplog) == ["Air backfill failed for Front (MAC1): HTTP 429"]
        assert caplog.records[-1].exc_info is not None

    @pytest.mark.asyncio
    async def test_summary_and_startup_holes(self, caplog: pytest.LogCaptureFixture) -> None:
        from juice.air_collector import _air_backfill_safe

        back = AirSensor(mac="MAC2", name="Back", online=False)
        front = AirSensor(mac="MAC1", name="Front", online=True)
        acct = MagicMock()
        acct.devices = AsyncMock(
            return_value=[
                (front, AirReading("MAC1", self.NOW)),
                (back, AirReading("MAC2", self.NOW)),
            ]
        )
        acct.history = AsyncMock(return_value=[])
        hole_start = datetime(2026, 12, 10, 22, 45, tzinfo=UTC)
        hole_end = datetime(2026, 12, 12, 3, 15, tzinfo=UTC)
        with Store(":memory:") as store:
            store.insert_air_readings(
                [
                    _row(self.NOW - timedelta(minutes=4)),
                    _row(hole_start, "MAC2"),
                    _row(hole_end, "MAC2"),
                    _row(self.NOW - timedelta(hours=41, minutes=12), "MAC2"),
                ]
            )
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                await _air_backfill_safe(acct, store, days=30, now=self.NOW, report_holes=True)
                await _air_backfill_safe(acct, store, days=14, now=self.NOW)
        assert _messages(caplog) == [
            "Air backfill: 0 new over 30 d across 2 sensors"
            " | Front online, last reading 4 min ago | Back offline, last reading 41.2 h ago",
            "Air hole not in Qingping: Back (MAC2) 2026-12-10 22:45Z → 2026-12-12 03:15Z (28.5 h)",
            "Air hole not in Qingping: Back (MAC2) 2026-12-12 03:15Z → 2026-12-19 18:48Z (183.6 h)",
            "Air backfill: 0 new over 14 d across 2 sensors"
            " | Front online, last reading 4 min ago | Back offline, last reading 41.2 h ago",
        ]

    @pytest.mark.asyncio
    async def test_no_hole_is_blamed_on_qingping_after_a_failed_fetch(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # The fetch never asked Qingping, so a hole it leaves says nothing
        # about what Qingping holds; the failure line is the whole story.
        from juice.air_collector import _air_backfill_safe

        back = AirSensor(mac="MAC2", name="Back", online=True)
        acct = MagicMock()
        acct.devices = AsyncMock(return_value=[(back, AirReading("MAC2", self.NOW))])
        acct.history = AsyncMock(side_effect=TimeoutError())
        with Store(":memory:") as store:
            store.insert_air_readings(
                [
                    _row(self.NOW - timedelta(days=3), "MAC2"),
                    _row(self.NOW - timedelta(minutes=5), "MAC2"),
                ]
            )
            with caplog.at_level(logging.INFO, "juice.air_collector"):
                await _air_backfill_safe(acct, store, days=30, now=self.NOW, report_holes=True)
        assert not any("hole" in m for m in _messages(caplog))
        assert _messages(caplog)[0] == "Air backfill failed for Back (MAC2): TimeoutError: "
