"""`POST /api/v2/air/ingest` — airtap's uplink into juice's air_readings.

Like the tap ingest socket, the route exists only when `JUICE_INGEST_TOKEN` is
set and is gated by that bearer token; here we also check it stores, dedupes and
rejects a malformed body.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice.floor_state import FloorState
from juice.server import create_app
from juice.store import Store

TOKEN = "s3cret-ingest-token"  # noqa: S105
URL = "/api/v2/air/ingest"
MAC = "582D34717E82"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


def _app(store: Store, token: str | None = TOKEN) -> web.Application:
    return create_app(FloorState(), store, dev_auth=True, ingest_token=token)


async def _client(store, token=TOKEN):
    client = TestClient(TestServer(_app(store, token=token)))
    await client.start_server()
    return client


def _row(minute=30, **kw):
    row = {
        "ts": f"2026-12-22T15:{minute:02d}:00+00:00",
        "mac": MAC,
        "temperature": 22.6,
        "humidity": 41.4,
        "co2": 500.0,
        "pm25": 42.0,
        "pm10": 44.0,
        "tvoc": 75.0,
        "noise": 70.0,
        "battery": 100.0,
    }
    row.update(kw)
    return row


def _fresh(secs_ago=0, **kw):
    # A reading timestamped ~now, so it falls inside the presence window and
    # refreshes the sensor's last_seen/online (unlike _row's fixed past ts).
    return _row(ts=(datetime.now(UTC) - timedelta(seconds=secs_ago)).isoformat(), **kw)


def test_route_only_exists_with_token(store):
    paths = {r.resource.canonical for r in _app(store, token=None).router.routes()}
    assert URL not in paths
    assert URL in {r.resource.canonical for r in _app(store).router.routes()}


async def test_rejected_without_token(store):
    client = await _client(store)
    try:
        resp = await client.post(URL, json=[_row()])
        assert resp.status == 401
    finally:
        await client.close()


async def test_stores_readings_with_token(store):
    client = await _client(store)
    try:
        resp = await client.post(
            URL, json=[_fresh(0), _fresh(30)], headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert resp.status == 200
        assert (await resp.json())["new"] == 2
    finally:
        await client.close()
    now = datetime.now(UTC).replace(tzinfo=None)
    hist = store.air_history(MAC, now - timedelta(minutes=5), now + timedelta(minutes=1))
    assert len(hist) == 2
    # a recent reading created/touched the sensor
    assert any(s["mac"] == MAC for s in store.list_air_sensors())


async def test_dedup_on_ts_mac(store):
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        first = await (await client.post(URL, json=[_row(30)], headers=h)).json()
        second = await (await client.post(URL, json=[_row(30)], headers=h)).json()
        assert first["new"] == 1
        assert second["new"] == 0  # same (ts, mac) → ignored
    finally:
        await client.close()


async def test_missing_metrics_stored_null(store):
    client = await _client(store)
    try:
        row = {"ts": "2026-12-22T15:30:00+00:00", "mac": MAC, "temperature": 22.6}
        resp = await client.post(URL, json=[row], headers={"Authorization": f"Bearer {TOKEN}"})
        assert resp.status == 200
    finally:
        await client.close()
    latest = store.air_latest()[MAC]
    assert latest["temperature"] == pytest.approx(22.6, abs=1e-4)
    assert latest["co2"] is None


async def test_bad_body_rejected(store):
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        assert (await client.post(URL, json={"not": "a list"}, headers=h)).status == 400
        assert (await client.post(URL, json=[{"mac": MAC}], headers=h)).status == 400  # no ts
        assert (await client.post(URL, json=[123], headers=h)).status == 400
    finally:
        await client.close()


async def test_invalid_ts_rejected_without_touching_sensor(store):
    # A bad ts is a 400 up front, before any write — the sensor is not created.
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        resp = await client.post(URL, json=[_row(ts="not-a-date")], headers=h)
        assert resp.status == 400
    finally:
        await client.close()
    assert store.list_air_sensors() == []


async def test_out_of_range_metric_stored_null(store):
    # A finite value beyond 32-bit FLOAT range would fail the ::FLOAT cast; the
    # handler folds it to NULL rather than 500 after touching the sensor.
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        resp = await client.post(URL, json=[_row(co2=1e100)], headers=h)
        assert resp.status == 200
    finally:
        await client.close()
    assert store.air_latest()[MAC]["co2"] is None


async def test_overflowing_integer_metric_stored_null(store):
    # float() of a huge JSON integer raises OverflowError before the magnitude
    # check; the handler must still fold it to NULL, not 500 the whole batch.
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        resp = await client.post(URL, json=[_row(co2=10**400)], headers=h)
        assert resp.status == 200
    finally:
        await client.close()
    assert store.air_latest()[MAC]["co2"] is None


async def test_clamped_temp_and_humidity_stored_null_keeping_the_rest(store):
    # The monitors occasionally send a firmware-clamped error mark (temperature
    # 50.0 C / humidity 100.0 %RH). juice nulls those two fields at the door, so
    # a clamp that reaches ingest after the one-time repair migration — e.g. from
    # an airtap not yet upgraded — is never stored. The good metrics in the same
    # row survive (fields nulled, not the whole row dropped).
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        resp = await client.post(URL, json=[_fresh(temperature=50.0, humidity=100.0)], headers=h)
        assert resp.status == 200
    finally:
        await client.close()
    latest = store.air_latest()[MAC]
    assert latest["temperature"] is None and latest["humidity"] is None
    assert latest["co2"] == pytest.approx(500.0)


async def test_plausible_temp_and_humidity_pass_through(store):
    # A normal indoor mark is untouched; the bounds sit far above museum air.
    client = await _client(store)
    try:
        h = {"Authorization": f"Bearer {TOKEN}"}
        resp = await client.post(URL, json=[_fresh(temperature=23.0, humidity=55.0)], headers=h)
        assert resp.status == 200
    finally:
        await client.close()
    latest = store.air_latest()[MAC]
    assert latest["temperature"] == pytest.approx(23.0)
    assert latest["humidity"] == pytest.approx(55.0)


async def test_recent_reading_marks_sensor_online(store):
    # A reading inside the presence window refreshes last_seen, so /air's
    # staleness check reports the monitor online.
    client = await _client(store)
    try:
        resp = await client.post(URL, json=[_fresh()], headers={"Authorization": f"Bearer {TOKEN}"})
        assert resp.status == 200
    finally:
        await client.close()
    stale_after = datetime.now(UTC) - timedelta(minutes=15)
    sensor = next(s for s in store.list_air_sensors(stale_after=stale_after) if s["mac"] == MAC)
    assert sensor["online"] is True


async def test_backlog_drain_does_not_mark_a_disconnected_sensor_online(store):
    # A monitor last genuinely seen an hour ago (it disconnected); then its
    # buffered backlog drains in. The old rows insert as history, but their
    # receipt must not refresh presence — last_seen stays old and /air's window
    # keeps reading the monitor offline, rather than lighting it up for 15 min.
    disconnected = datetime.now(UTC) - timedelta(hours=1)
    store.touch_air_sensor(MAC, disconnected)
    client = await _client(store)
    try:
        backlog = _row(ts=(disconnected + timedelta(minutes=5)).isoformat())  # ~55 min old
        resp = await client.post(URL, json=[backlog], headers={"Authorization": f"Bearer {TOKEN}"})
        assert resp.status == 200
    finally:
        await client.close()
    now = datetime.now(UTC)
    # The backlog row is stored as history ...
    hist = store.air_history(
        MAC, (now - timedelta(hours=2)).replace(tzinfo=None), now.replace(tzinfo=None)
    )
    assert len(hist) == 1
    # ... but last_seen was not bumped to now, so the monitor still reads offline
    # (if the row had touched presence, last_seen=now would read it online here).
    stale_after = now - timedelta(minutes=15)
    sensor = next(s for s in store.list_air_sensors(stale_after=stale_after) if s["mac"] == MAC)
    assert sensor["online"] is False


async def test_backlog_only_monitor_is_registered_offline(store):
    # A monitor never seen live, whose only rows are an old backlog drain, still
    # gets an air_sensors row so /api/air can list it — but offline, not present.
    client = await _client(store)
    try:
        old = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
        resp = await client.post(
            URL, json=[_row(ts=old)], headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert resp.status == 200
    finally:
        await client.close()
    stale_after = datetime.now(UTC) - timedelta(minutes=15)
    sensors = {s["mac"]: s for s in store.list_air_sensors(stale_after=stale_after)}
    assert MAC in sensors  # registered, so the dashboard can show it
    assert sensors[MAC]["online"] is False  # but not marked present
