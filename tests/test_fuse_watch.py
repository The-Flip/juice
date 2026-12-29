"""The fuse watch on live readings: what it says, once, and all it must not do."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from juice import discord, fuse_watch
from juice.floor_state import FloorState
from juice.fuse import FuseLimits
from juice.store import Store

T0 = datetime(2026, 12, 9, 19, 0, 0, tzinfo=UTC)
LIMITS = FuseLimits(play_w=134.0, margin=1.15, idle_w=44.0, steady_w=None)


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


@pytest.fixture
def floor(store: Store, monkeypatch: pytest.MonkeyPatch):
    """Derby Day on an outlet, and the Discord posts it causes."""
    plug_id = store.ensure_plug("d1", "c01", "Derby Day - M0005")
    store.ensure_machine("M0005", "Derby Day")
    state = FloorState()
    state.assignments[plug_id] = ("Derby Day", "M0005", 1956)
    state.plug_objects[plug_id] = AsyncMock()
    state.fuse_limits["M0005"] = LIMITS
    state.alert_webhook_url = "https://discord.example/secret"
    state.public_url = "https://juice.example"
    posts: list[str] = []

    async def post(_url: str, text: str) -> bool:
        posts.append(text)
        return True

    monkeypatch.setattr(discord, "post", post)
    return state, plug_id, posts


async def feed(state, store, plug_id, watts, *, start=0) -> int:
    for i, w in enumerate(watts):
        fuse_watch.watch(state, store, plug_id, T0 + timedelta(seconds=start + i), w)
    await asyncio.gather(*state.alert_tasks)
    return start + len(watts)


class TestWatch:
    @pytest.mark.asyncio
    async def test_a_stuck_coil_is_told_and_nothing_is_switched(self, store, floor) -> None:
        state, plug_id, posts = floor
        await feed(state, store, plug_id, [47.0] * 120 + [88.0] * 500)

        assert len(posts) == 1
        assert "Derby Day" in posts[0]
        assert "88 W" in posts[0]
        assert "NOT turned it off" in posts[0]
        assert "https://juice.example/m/M0005" in posts[0]
        (row,) = store.recent_power_events(limit=10)
        assert (row["source"], row["action"], row["result"]) == ("stuck_load", "turn_off", "shadow")
        # The old pages read every `turn_off` as done.
        assert store.recent_power_events(limit=10, locks=False) == []
        state.plug_objects[plug_id].turn_off.assert_not_called()
        assert state.lock_modes == {}

    @pytest.mark.asyncio
    async def test_it_is_said_again_while_stuck_and_when_it_is_over(self, store, floor) -> None:
        state, plug_id, posts = floor
        at = await feed(state, store, plug_id, [47.0] * 120 + [88.0] * 800)
        await feed(state, store, plug_id, [47.0] * 100, start=at)

        assert len(posts) == 3
        assert "still a steady 88 W, 10 minutes after the first alert" in posts[1]
        assert "NOT turned it off" in posts[1]
        assert "the steady load is gone" in posts[2]
        assert "it is drawing 47 W" in posts[2]
        assert all("https://juice.example/m/M0005" in p for p in posts)
        # The history has the episode, not each reminder of it.
        assert len(store.recent_power_events(limit=10)) == 1

    @pytest.mark.asyncio
    async def test_turned_off_is_said_as_that(self, store, floor) -> None:
        state, plug_id, posts = floor
        await feed(state, store, plug_id, [88.0] * 200 + [0.0] * 100)
        assert len(posts) == 2
        assert "it is off" in posts[1]

    @pytest.mark.asyncio
    async def test_a_heavy_load_opens_the_fuse(self, store, floor) -> None:
        state, plug_id, posts = floor
        await feed(state, store, plug_id, [47.0] * 60 + [300.0] * 60)
        assert len(posts) == 1
        assert "its limit is 154 W" in posts[0]
        assert [r["source"] for r in store.recent_power_events(limit=10)] == ["fuse"]

    @pytest.mark.asyncio
    async def test_a_game_with_no_limits_is_not_watched(self, store, floor) -> None:
        state, plug_id, posts = floor
        state.fuse_limits.clear()
        await feed(state, store, plug_id, [500.0] * 300)
        assert posts == []
        assert fuse_watch.uncovered(state) == [("M0005", "Derby Day")]

    @pytest.mark.asyncio
    async def test_it_can_be_turned_off(self, store, floor) -> None:
        state, plug_id, posts = floor
        state.fuse_watch_on = False
        await feed(state, store, plug_id, [500.0] * 300)
        assert posts == []

    @pytest.mark.asyncio
    async def test_another_game_on_the_outlet_starts_cold(self, store, floor) -> None:
        state, plug_id, posts = floor
        at = await feed(state, store, plug_id, [150.0 + i % 40 for i in range(50)])
        store.ensure_machine("M0006", "Roto Pool")
        state.assignments[plug_id] = ("Roto Pool", "M0006", 1958)
        state.fuse_limits["M0006"] = LIMITS
        await feed(state, store, plug_id, [150.0 + i % 40 for i in range(50)], start=at)
        assert posts == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("how", ["unassigned", "no limits", "off"])
    async def test_an_episode_does_not_outlive_the_watch(self, store, floor, how) -> None:
        state, plug_id, posts = floor
        at = await feed(state, store, plug_id, [88.0] * 200)
        game = state.assignments[plug_id]
        if how == "unassigned":
            del state.assignments[plug_id]
        elif how == "no limits":
            state.fuse_limits.clear()
        else:
            state.fuse_watch_on = False
        at = await feed(state, store, plug_id, [47.0] * 700, start=at)
        state.assignments[plug_id] = game
        state.fuse_limits["M0005"] = LIMITS
        state.fuse_watch_on = True
        await feed(state, store, plug_id, [88.0] * 200, start=at)

        assert len(posts) == 2
        assert "after the first alert" not in posts[1]
        assert len(store.recent_power_events(limit=10)) == 2

    @pytest.mark.asyncio
    async def test_unassigning_ends_the_episode_with_no_reading_between(self, store, floor) -> None:
        from juice.collector_tap import _unassign

        state, plug_id, posts = floor
        at = await feed(state, store, plug_id, [88.0] * 200)
        game = state.assignments[plug_id]
        _unassign(state, store, plug_id, T0 + timedelta(seconds=at))
        state.assignments[plug_id] = game
        await feed(state, store, plug_id, [88.0] * 200, start=at + 3600)

        assert len(posts) == 2
        assert "after the first alert" not in posts[1]
        assert len(store.recent_power_events(limit=10)) == 2

    @pytest.mark.asyncio
    async def test_a_new_limit_applies_to_the_next_reading(self, store, floor) -> None:
        state, plug_id, posts = floor
        at = await feed(state, store, plug_id, [100.0, 140.0] * 100)
        assert posts == []
        state.fuse_limits["M0005"] = FuseLimits(60.0, 1.15, 44.0, None)
        await feed(state, store, plug_id, [100.0], start=at)
        assert len(posts) == 1

    @pytest.mark.asyncio
    async def test_no_webhook_still_leaves_a_record(self, store, floor) -> None:
        state, plug_id, posts = floor
        state.alert_webhook_url = None
        await feed(state, store, plug_id, [300.0] * 60)
        assert posts == []
        assert len(store.recent_power_events(limit=10)) == 1

    @pytest.mark.asyncio
    async def test_it_never_raises_and_says_so_once(
        self, store, floor, monkeypatch, caplog
    ) -> None:
        state, plug_id, _posts = floor

        def broken(*_args):
            raise RuntimeError("boom")

        monkeypatch.setattr("juice.fuse.VirtualFuse.add", broken)
        await feed(state, store, plug_id, [100.0] * 50)
        assert caplog.text.count("Fuse watch failed") == 1

    @pytest.mark.asyncio
    async def test_the_alert_is_sent_though_the_record_fails(
        self, store, floor, monkeypatch
    ) -> None:
        state, plug_id, posts = floor

        def broken(*_args, **_kwargs):
            raise RuntimeError("disk full")

        monkeypatch.setattr(store, "record_power_event", broken)
        await feed(state, store, plug_id, [300.0] * 60)
        assert len(posts) == 1


class TestConfigure:
    def test_reads_the_settings_and_the_stored_limits(self, store, monkeypatch, caplog) -> None:
        store.ensure_machine("M0005", "Derby Day")
        store.add_fuse_limits({"M0005": LIMITS}, set_at=T0, note=None)
        monkeypatch.setenv("JUICE_ALERT_WEBHOOK_URL", "https://discord.example/secret")
        monkeypatch.setenv("JUICE_FUSE_WATCH", "off")
        state = FloorState()
        with caplog.at_level(logging.INFO):
            fuse_watch.configure(state, store)
        assert state.fuse_limits == {"M0005": LIMITS}
        assert state.fuse_watch_on is False
        assert "secret" not in caplog.text
        assert "secret" not in repr(state)


class TestLiveFrames:
    @pytest.mark.asyncio
    async def test_every_live_reading_reaches_it_and_the_guard_still_runs(
        self, store, floor, monkeypatch
    ) -> None:
        from juice.collector_tap import apply_live

        state, plug_id, _posts = floor
        state.plugs[plug_id] = ("d1", "c01", "Derby Day - M0005")
        guarded = AsyncMock()
        monkeypatch.setattr("juice.collector_tap.check_overload", guarded)
        monkeypatch.setattr("juice.fuse_watch._watch", lambda *_a: 1 / 0)
        row = [int(T0.timestamp() * 1000), "d1", "c01", 1, 88_000, 120_000, None, None]
        await apply_live(state, store, [row], now=T0)
        guarded.assert_awaited_once()


class TestDiscord:
    async def _serve(self, statuses: list[int]):
        seen: list[dict] = []

        async def hook(request: web.Request) -> web.Response:
            seen.append(await request.json())
            return web.Response(status=statuses[min(len(seen), len(statuses)) - 1])

        app = web.Application()
        app.router.add_post("/hook/secret", hook)
        client = TestClient(TestServer(app))
        await client.start_server()
        return client, str(client.make_url("/hook/secret")), seen

    @pytest.fixture(autouse=True)
    def _no_wait(self, monkeypatch):
        monkeypatch.setattr(discord, "RETRY_AFTER_S", 0)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("statuses", "sent", "tries"),
        [([204], True, 1), ([503, 204], True, 2), ([500], False, 2), ([404], False, 1)],
    )
    async def test_tries_twice_unless_it_is_hopeless(self, statuses, sent, tries, caplog) -> None:
        client, url, seen = await self._serve(statuses)
        async with client:
            assert await discord.post(url, "@everyone hello") is sent
        assert len(seen) == tries
        assert seen[0]["allowed_mentions"] == {"parse": []}
        # Not the whole log: the stand-in server writes its own access line.
        ours = [r.getMessage() for r in caplog.records if r.name == "juice.discord"]
        assert not any("secret" in line for line in ours)

    @pytest.mark.asyncio
    async def test_an_unreachable_or_wrong_address_does_not_raise_or_leak(self, caplog) -> None:
        for url in ("http://127.0.0.1:1/secret", "not a url/secret"):
            assert await discord.post(url, "x") is False
        assert "secret" not in caplog.text
