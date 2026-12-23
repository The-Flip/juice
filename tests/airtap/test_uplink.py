"""The uplink: POST, ack-on-2xx durability, and backoff on failure."""

from __future__ import annotations

from datetime import UTC, datetime

import aiohttp
import pytest
from aioresponses import aioresponses

from airtap.buffer import Buffer
from airtap.config import Uplink as UplinkConfig
from airtap.readings import Offset, Reading, to_juice_row
from airtap.uplink import Uplink

URL = "https://juice.example/api/v2/air/ingest"
TS = datetime(2026, 12, 22, 15, 30, tzinfo=UTC)


def _buffer_with(tmp_path, n):
    buf = Buffer(tmp_path / "b.db")
    for i in range(n):
        r = Reading(ts=TS.replace(minute=30 + i), mac="AA", pm25=float(i))
        buf.append(r, to_juice_row(r, Offset()))
    return buf


def _cfg(**kw):
    return UplinkConfig(url=URL, token="tok", enabled=True, **kw)


async def test_flush_sends_and_marks_sent(tmp_path):
    buf = _buffer_with(tmp_path, 3)
    up = Uplink(_cfg(), buf)
    with aioresponses() as m:
        m.post(URL, payload={"new": 3})
        async with aiohttp.ClientSession() as s:
            sent = await up.flush_once(s)
    assert sent == 3
    assert buf.pending_count() == 0


async def test_failure_leaves_rows_unsent(tmp_path):
    buf = _buffer_with(tmp_path, 2)
    up = Uplink(_cfg(), buf)
    with aioresponses() as m:
        m.post(URL, status=503, body="busy")
        async with aiohttp.ClientSession() as s:
            with pytest.raises(RuntimeError):
                await up.flush_once(s)
    assert buf.pending_count() == 2  # nothing acked → nothing marked sent


async def test_non_2xx_is_not_an_ack(tmp_path):
    # aiohttp can return a 3xx (e.g. a 302 without Location) without raising;
    # only a 2xx means juice stored the rows, so a 302 must leave them unsent.
    buf = _buffer_with(tmp_path, 2)
    up = Uplink(_cfg(), buf)
    with aioresponses() as m:
        m.post(URL, status=302, payload={"new": 2})
        async with aiohttp.ClientSession() as s:
            with pytest.raises(RuntimeError):
                await up.flush_once(s)
    assert buf.pending_count() == 2


async def test_redirect_is_not_followed_or_acked(tmp_path):
    # A 302 with a Location must not be chased to its target: following it could
    # reach a 200 (an HTML page) that juice never used to store the rows, which
    # would falsely ack them. Redirects off → the guard sees the 302 and raises.
    buf = _buffer_with(tmp_path, 2)
    up = Uplink(_cfg(), buf)
    with aioresponses() as m:
        m.post(URL, status=302, headers={"Location": "https://juice.example/elsewhere"})
        # Where it would land if followed — a 200 that must never be reached.
        m.get("https://juice.example/elsewhere", status=200, payload={"new": 2})
        async with aiohttp.ClientSession() as s:
            with pytest.raises(RuntimeError):
                await up.flush_once(s)
    assert buf.pending_count() == 2


async def test_sends_bearer_token_and_json_body(tmp_path):
    buf = _buffer_with(tmp_path, 1)
    up = Uplink(_cfg(), buf)
    captured = {}
    with aioresponses() as m:

        def cb(url, **kw):
            captured["headers"] = kw["headers"]
            captured["json"] = kw["json"]
            from aioresponses.core import CallbackResult

            return CallbackResult(status=200, payload={"new": 1})

        m.post(URL, callback=cb)
        async with aiohttp.ClientSession() as s:
            await up.flush_once(s)
    assert captured["headers"]["Authorization"] == "Bearer tok"
    assert captured["json"][0]["mac"] == "AA"
    assert "temperature" in captured["json"][0] and "light" not in captured["json"][0]


async def test_batches_in_chunks(tmp_path):
    buf = _buffer_with(tmp_path, 5)
    up = Uplink(_cfg(batch_rows=2), buf)
    with aioresponses() as m:
        m.post(URL, payload={"new": 2})
        m.post(URL, payload={"new": 2})
        m.post(URL, payload={"new": 1})
        async with aiohttp.ClientSession() as s:
            sent = await up.flush_once(s)
    assert sent == 5
    assert buf.pending_count() == 0
