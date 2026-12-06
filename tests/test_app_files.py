"""The v2 web app served at the root: its built files, and index.html for every
screen's address so a deep link or a reload works (the app routes itself).
v1 lives at /old/, and the addresses the app and v1 used to have redirect."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from juice.app_files import V1_PAGES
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
    (built / "robots.txt").write_text("User-agent: *")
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
            resp = await client.get("/")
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
                "/games",
                "/games?sort=year",
                "/m/M0021",
                "/outlets/8006A1B2",
                "/no/such/page",
            ):
                resp = await client.get(path)
                assert resp.status == 200, path
                assert await resp.text() == INDEX, path
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_its_old_addresses_redirect_to_the_root(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            for old, new in (
                ("/app", "/"),
                ("/app/", "/"),
                ("/app/m/M0021", "/m/M0021"),
                ("/app/games?sort=year", "/games?sort=year"),
                # Never to another origin.
                ("/app//evil.example/x", "/evil.example/x"),
            ):
                resp = await client.get(old, allow_redirects=False)
                # Temporary while the move settles: a cached 301 outlives a rollback.
                assert resp.status == 302, old
                assert resp.headers["Location"] == new, old
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_api_and_old_addresses_are_never_the_page(self, store: Store, dist: Path) -> None:
        """A mistyped API URL or a missing v1 page is never handed the app."""
        client = await _client(store, dist)
        try:
            for path in ("/api/no-such-thing", "/api/v2/no-such-thing", "/old/no-such-page"):
                resp = await client.get(path, allow_redirects=False)
                # Anonymous here, so the gate answers first (401 / to login).
                assert resp.status in (302, 401, 404), path
                assert await resp.text() != INDEX, path
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_v1_still_answers_its_own_routes(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            resp = await client.get("/api/machines")
            assert resp.status == 200
            assert resp.headers["Content-Type"].startswith("application/json")
            resp = await client.get("/old/")
            assert resp.status == 200
            assert await resp.text() != INDEX
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_built_files_are_served_and_kept(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            resp = await client.get("/assets/index-3f2a1c.js")
            assert resp.status == 200
            assert await resp.text() == "console.log('juice')"
            assert "javascript" in resp.headers["Content-Type"]
            # Named for their content, so a browser may keep them for good.
            assert "immutable" in resp.headers["Cache-Control"]

            resp = await client.get("/robots.txt")
            assert resp.status == 200
            assert await resp.text() == "User-agent: *"
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_a_missing_file_is_a_404_not_the_page(self, store: Store, dist: Path) -> None:
        """An old tab asking for a file a new build replaced must fail as a
        script, not be handed HTML to run."""
        client = await _client(store, dist)
        try:
            resp = await client.get("/assets/index-0ld.js")
            assert resp.status == 404
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_nothing_outside_the_build_is_served(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            for path in (
                "/../secret.txt",
                "/%2e%2e/secret.txt",
                "/assets/%2e%2e/%2e%2e/secret.txt",
            ):
                resp = await client.get(path)
                assert "not for the web" not in await resp.text(), path
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_unbuilt_the_root_is_v1(self, store: Store, tmp_path: Path) -> None:
        """A plain checkout has no app to serve, so the root goes to v1 rather
        than answering nothing."""
        client = await _client(store, tmp_path / "never-built")
        try:
            resp = await client.get("/", allow_redirects=False)
            assert resp.status == 302
            assert resp.headers["Location"] == "/old/"
        finally:
            await client.close()


class TestV1MovedToOld:
    def test_no_redirect_takes_an_address_the_app_routes(self) -> None:
        """A v1 redirect on a path the app also routes would send a reload or a
        shared link of that screen to v1. When the app gets one (the IA plans
        Usage at /usage), the redirect must go."""
        routes = (Path(__file__).parent.parent / "app" / "src" / "routes.tsx").read_text()
        app_firsts = {p.split("/")[0] for p in re.findall(r"path: '([^']+)'", routes)}
        assert "games" in app_firsts  # the parse found the routes
        redirected = {p.strip("/").split("/")[0] for p in V1_PAGES}
        assert not (app_firsts & redirected)

    @pytest.mark.asyncio
    async def test_v1_addresses_redirect_under_old(self, store: Store, dist: Path) -> None:
        """Bookmarks and FlipFix overload reports point at v1's old addresses."""
        client = await _client(store, dist)
        try:
            for old, new in (
                ("/old", "/old/"),
                ("/machine/7", "/old/machine/7"),
                ("/strip/8006A1B2", "/old/strip/8006A1B2"),
                ("/circuit/3", "/old/circuit/3"),
                ("/usage", "/old/usage"),
                ("/usage?days=7", "/old/usage?days=7"),
                ("/air", "/old/air"),
                ("/events", "/old/events"),
            ):
                resp = await client.get(old, allow_redirects=False)
                assert resp.status == 302, old
                assert resp.headers["Location"] == new, old
        finally:
            await client.close()

    @pytest.mark.asyncio
    async def test_a_visitor_reads_v1_under_old(self, store: Store, dist: Path) -> None:
        client = await _client(store, dist)
        try:
            for path in ("/old/", "/old/usage", "/old/air"):
                resp = await client.get(path, allow_redirects=False)
                assert resp.status == 200, path
        finally:
            await client.close()
