"""`/api/v2/fuse-limits` and the command that drives it."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from aiohttp.test_utils import TestClient, TestServer
from click.testing import CliRunner

from juice.cli import cli
from juice.floor_state import FloorState
from juice.fuse import FuseLimits
from juice.server import create_app
from juice.store import Store

TOKEN = "s3cret-ingest-token"  # noqa: S105
AUTH = {"Authorization": f"Bearer {TOKEN}"}
URL = "/api/v2/fuse-limits"


def row(asset_id="M0005", **kw) -> dict:
    base = {"play_w": 100.0, "margin": 1.15, "idle_w": 44.0, "steady_w": None}
    return {"asset_id": asset_id, **base, **kw}


@pytest.fixture
def store():
    with Store(":memory:") as s:
        s.ensure_machine("M0005", "Derby Day")
        s.ensure_machine("M0003", "Trade Winds")
        yield s


@pytest.fixture
def state() -> FloorState:
    state = FloorState()
    state.assignments[1] = ("Derby Day", "M0005", 1956)
    state.assignments[2] = ("Trade Winds", "M0003", 1962)
    return state


async def client_for(state, store, token=TOKEN) -> TestClient:
    client = TestClient(TestServer(create_app(state, store, dev_auth=True, ingest_token=token)))
    await client.start_server()
    return client


class TestRoute:
    @pytest.mark.asyncio
    async def test_a_put_applies_at_once_and_is_kept(self, state, store) -> None:
        async with await client_for(state, store) as client:
            resp = await client.put(URL, json={"limits": [row()], "note": "first"}, headers=AUTH)
            assert resp.status == 200
            body = await resp.json()
        assert state.fuse_limits == {"M0005": FuseLimits(100.0, 1.15, 44.0, None)}
        assert store.get_fuse_limits()["M0005"].note == "first"
        assert body["limits"][0]["limit_w"] == 115.0
        assert body["uncovered"] == [{"asset_id": "M0003", "name": "Trade Winds"}]

    @pytest.mark.asyncio
    async def test_the_newest_applies_and_the_others_stay(self, state, store) -> None:
        async with await client_for(state, store) as client:
            both = [row(), row("M0003", play_w=90.0)]
            await client.put(URL, json={"limits": both}, headers=AUTH)
            await client.put(URL, json={"limits": [row(play_w=120.0)]}, headers=AUTH)
        assert state.fuse_limits["M0005"].play_w == 120.0
        assert state.fuse_limits["M0003"].play_w == 90.0
        assert store._conn.execute("SELECT count(*) FROM fuse_limits").fetchall() == [(3,)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer wrong"}])
    async def test_needs_the_token(self, state, store, headers) -> None:
        async with await client_for(state, store) as client:
            assert (await client.get(URL, headers=headers)).status == 401
            put = await client.put(URL, json={"limits": [row()]}, headers=headers)
            assert put.status == 401
        assert store.get_fuse_limits() == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "bad",
        [
            row("M9999"),
            row(play_w=-1),
            row(play_w="100"),
            row(play_w=True),
            row(play_w=10**400),
            row(margin=0.5),
            row(idle_w=1e9),
            row(steady_w=20.0),
            {"asset_id": "M0005", "play_w": 1},
            row(extra=1),
            "M0005",
        ],
    )
    async def test_one_bad_row_saves_nothing(self, state, store, bad) -> None:
        async with await client_for(state, store) as client:
            resp = await client.put(URL, json={"limits": [row("M0003"), bad]}, headers=AUTH)
            assert resp.status == 400
        assert store.get_fuse_limits() == {}
        assert state.fuse_limits == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body", ["[]", "nonsense", '{"limits": []}', json.dumps({"limits": [row(), row()]})]
    )
    async def test_a_malformed_body_is_refused(self, state, store, body) -> None:
        async with await client_for(state, store) as client:
            assert (await client.put(URL, data=body, headers=AUTH)).status == 400

    def test_they_survive_a_restart(self, tmp_path) -> None:
        path = str(tmp_path / "j.duckdb")
        limits = FuseLimits(100.0, 1.15, 44.0, 95.0)
        with Store(path) as s:
            s.ensure_machine("M0005", "Derby Day")
            s.add_fuse_limits({"M0005": limits}, set_at=datetime.now(UTC), note=None)
        with Store(path) as s:
            assert s.get_fuse_limits()["M0005"].limits == limits


class TestCommand:
    @pytest.fixture
    def run(self, monkeypatch):
        """The command against a stand-in server that keeps what it is sent."""
        held = {"limits": {}, "puts": 0}

        async def request(_self, method, body):
            if method == "PUT":
                held["puts"] += 1
                for r in body["limits"]:
                    held["limits"][r["asset_id"]] = {
                        **r,
                        "set_at": "2026-12-25T00:00:00Z",
                        "note": body["note"],
                    }
            return {"watching": True, "limits": list(held["limits"].values()), "uncovered": []}

        monkeypatch.setattr("juice.fuse_client.Client._request", request)

        def run(*args, **kw):
            return CliRunner().invoke(cli, ["fuse-limits", "--token", "t", *args], **kw), held

        return run

    def test_push_shows_the_change_and_asks(self, run, tmp_path) -> None:
        file = tmp_path / "l.json"
        file.write_text(json.dumps({"limits": [row(), row("M0003")]}))
        result, held = run("push", str(file), input="n\n")
        assert "M0005  new: fuse 115 W" in result.output
        assert result.exit_code != 0 and held["puts"] == 0
        result, held = run("push", str(file), input="y\n")
        assert result.exit_code == 0 and set(held["limits"]) == {"M0005", "M0003"}
        result, held = run("push", str(file))
        assert "Nothing would change" in result.output and held["puts"] == 1

    def test_set_changes_only_what_is_named(self, run, tmp_path) -> None:
        file = tmp_path / "l.json"
        file.write_text(json.dumps({"limits": [row(steady_w=90.0), row("M0003")]}))
        run("push", str(file), "--yes")
        result, held = run("set", "M0005", "--play", "120", "--note", "coils", "--yes")
        assert result.exit_code == 0, result.output
        assert held["limits"]["M0005"]["play_w"] == 120.0
        assert held["limits"]["M0005"]["steady_w"] == 90.0
        assert held["limits"]["M0003"]["play_w"] == 100.0
        _, held = run("set", "--all", "--margin", "1.3", "--yes")
        assert {r["margin"] for r in held["limits"].values()} == {1.3}
        _, held = run("set", "M0005", "--no-steady", "--yes")
        assert held["limits"]["M0005"]["steady_w"] is None

    @pytest.mark.parametrize(
        "args",
        [
            ("set",),
            ("set", "--all"),
            ("set", "M1", "--all", "--play", "9"),
            ("set", "M1", "--play", "9"),
        ],
    )
    def test_set_refuses_what_it_cannot_do(self, run, args) -> None:
        result, held = run(*args)
        assert result.exit_code != 0 and held["puts"] == 0
