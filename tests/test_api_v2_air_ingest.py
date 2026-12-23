"""`POST /api/v2/air/ingest` — airtap's uplink into juice's air_readings.

Like the tap ingest socket, the route exists only when `JUICE_INGEST_TOKEN` is
set and is gated by that bearer token; here we also check it stores, dedupes and
rejects a malformed body.
"""

from __future__ import annotations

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
            URL, json=[_row(30), _row(31)], headers={"Authorization": f"Bearer {TOKEN}"}
        )
        assert resp.status == 200
        assert (await resp.json())["new"] == 2
    finally:
        await client.close()
    hist = store.air_history(
        MAC,
        __import__("datetime").datetime(2026, 12, 22),
        __import__("datetime").datetime(2026, 12, 23),
    )
    assert len(hist) == 2
    # the sensor was created/touched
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
