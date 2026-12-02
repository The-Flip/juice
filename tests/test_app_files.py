"""The v2 web app served at /app/: its built files, and index.html for every
screen's address so a deep link or a reload works (the app routes itself)."""

from __future__ import annotations

from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.floor_state import FloorState
from juice.server import create_app
from juice.store import Store

INDEX = "<!doctype html><title>juice</title><div id=root></div>"


@pytest.fixture
def store():
    with Store(":memory:") as s:
        yield s


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    """A built app, as `npm run build` leaves it, beside a file it must not serve."""
    built = tmp_path / "dist"
    (built / "assets").mkdir(parents=True)
    (built / "index.html").write_text(INDEX)
    (built / "assets" / "index-3f2a1c.js").write_text("console.log('juice')")
    (built / "favicon.svg").write_text("<svg/>")
    (tmp_path / "secret.txt").write_text("not for the web")
    return built


async def _client(store: Store, dist: Path | None) -> TestClient:
    # Dev auth: the gate is up and nobody is signed in, as for a visitor.
    app = create_app(FloorState(), store, dev_auth=True, app_dist=dist)
    client = TestClient(TestServer(app))
    await client.start_server()
    return client


class TestTheApp:
    @pytest.mark.asyncio
    async def test_a_visitor_gets_the_app(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            resp = await client.get("/app/")
            assert resp.status == 200
            assert await resp.text() == INDEX
            assert resp.headers["Content-Type"].startswith("text/html")
            # A new build must reach a reload at once.
            assert resp.headers["Cache-Control"] == "no-cache"
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_every_screen_address_is_the_app(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            for path in (
                "/app/machines",
                "/app/machines?sort=year",
                "/app/m/M0021",
                "/app/no/such/page",
            ):
                resp = await client.get(path)
                assert resp.status == 200, path
                assert await resp.text() == INDEX, path
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_without_the_slash_it_redirects(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            resp = await client.get("/app", allow_redirects=False)
            assert resp.status in (301, 302, 308)
            assert resp.headers["Location"] == "/app/"
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_built_files_are_served_and_kept(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            resp = await client.get("/app/assets/index-3f2a1c.js")
            assert resp.status == 200
            assert await resp.text() == "console.log('juice')"
            assert "javascript" in resp.headers["Content-Type"]
            # Named for their content, so a browser may keep them for good.
            assert "immutable" in resp.headers["Cache-Control"]

            resp = await client.get("/app/favicon.svg")
            assert resp.status == 200
            assert await resp.text() == "<svg/>"
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_a_missing_file_is_a_404_not_the_page(self, store: Store, dist: Path) -> None:
        """An old tab asking for a file a new build replaced must fail as a
        script, not be handed HTML to run."""
        client = await _client(store, dist)
        try:
            resp = await client.get("/app/assets/index-0ld.js")
            assert resp.status == 404
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_nothing_outside_the_build_is_served(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            for path in (
                "/app/../secret.txt",
                "/app/%2e%2e/secret.txt",
                "/app/assets/%2e%2e/%2e%2e/secret.txt",
            ):
                resp = await client.get(path)
                assert "not for the web" not in await resp.text(), path
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_unbuilt_it_is_not_there(self, store: Store, tmp_path: Path) -> None:
        client = await _client(store, tmp_path / "never-built")
        try:
            resp = await client.get("/app/", allow_redirects=False)
            assert resp.status == 404
        finally:
            await client.close()
