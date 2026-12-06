"""The v2 web app (`app/`), served at the root, with v1 under /old/.

`npm run build` in `app/` leaves the app in `app/dist`: an `index.html` and
content-named files under `assets/`. The Docker image builds it in a Node
stage and copies it to the same place, so this finds it the same way locally
and in production. Unbuilt (a plain checkout, the Python tests), the root
redirects to v1 at /old/ instead.

The app routes itself, so every address that no other route claims and that
isn't a built file answers with `index.html`: a deep link or a reload of
`/m/M0021` works. Three kinds of address never get the page: a missing file
under `assets/` (a tab still running an old build must fail to load a
replaced script rather than be handed HTML), and anything under `api/` or
`old/`, which the app's route doesn't match at all, so a typo there gets
whatever the gate and the router give any unknown address.

The app used to live at /app/; those addresses redirect to the root.
"""

from __future__ import annotations

from pathlib import Path

from aiohttp import web

from juice.api.access import Access, access

# app/dist beside the juice package: the repo locally, /app/app/dist in the image.
APP_DIST = Path(__file__).resolve().parent.parent / "app" / "dist"

# Where v1's pages live now that the app has the root.
V1 = "/old"

# Named for their content by Vite, so a browser may keep them for good.
_KEEP = {"Cache-Control": "public, max-age=31536000, immutable"}
# The page names this build's files: always ask whether it changed.
_ASK = {"Cache-Control": "no-cache"}


def _moved(path: str, request: web.Request) -> web.HTTPFound:
    """A redirect to `path`, keeping the query. 302 while the move settles: a
    browser keeps a 301 past a rollback."""
    query = request.rel_url.raw_query_string
    return web.HTTPFound(f"{path}?{query}" if query else path)


@access(Access.ANON_READ)
async def _from_app_prefix(request: web.Request) -> web.StreamResponse:
    # The raw path, so an escaped segment stays escaped; one leading slash,
    # so /app//evil.example can't become a redirect to another origin.
    tail = request.rel_url.raw_path.removeprefix("/app").lstrip("/")
    raise _moved(f"/{tail}", request)


def add_app_routes(app: web.Application, dist: Path) -> None:
    """Serve the built app at the root, if it has been built.

    Register this after every other route: its catch-all must only see what
    nothing else claimed.
    """
    app.router.add_get("/app", _from_app_prefix)
    app.router.add_get("/app/{tail:.*}", _from_app_prefix)

    root = dist.resolve()
    index = root / "index.html"
    if not index.is_file():

        @access(Access.ANON_READ)
        async def to_v1(_request: web.Request) -> web.StreamResponse:
            raise web.HTTPFound(f"{V1}/")

        app.router.add_get("/", to_v1)
        return

    @access(Access.ANON_READ)
    async def serve(request: web.Request) -> web.StreamResponse:
        tail = request.match_info["tail"]
        wanted = (root / tail).resolve()
        if wanted != root and wanted.is_relative_to(root) and wanted.is_file():
            headers = _KEEP if wanted.is_relative_to(root / "assets") else _ASK
            return web.FileResponse(wanted, headers=headers)
        if tail.startswith("assets/") or not wanted.is_relative_to(root):
            raise web.HTTPNotFound()
        return web.FileResponse(index, headers=_ASK)

    # Never api/ or old/: an unknown address there must fall through to the
    # gate as before (a 401 for an anonymous API caller, which hides whether
    # the path exists), not be answered by the app.
    app.router.add_get(r"/{tail:(?!(?:api|old)(?:/|$)).*}", serve)


# v1's page addresses from before it moved under /old.
V1_PAGES = (
    "/machine/{plug_id}",
    "/strip/{device_id}",
    "/circuit/{id}",
    "/usage",
    "/air",
    "/events",
)


def add_v1_redirects(app: web.Application) -> None:
    """v1's pages moved under /old; its old addresses (bookmarks, FlipFix
    overload reports) follow them there."""

    @access(Access.ANON_READ)
    async def to_old(request: web.Request) -> web.StreamResponse:
        raise _moved(f"{V1}{request.rel_url.raw_path}", request)

    @access(Access.ANON_READ)
    async def old_root(request: web.Request) -> web.StreamResponse:
        raise _moved(f"{V1}/", request)

    app.router.add_get(V1, old_root)
    # Each is v1's alone today. The IA gives the app a Usage screen at /usage:
    # when an app route takes one of these, delete it here, or a reload or a
    # shared link would land in v1 (tests/test_app_files.py checks app/src/routes.tsx).
    for path in V1_PAGES:
        app.router.add_get(path, to_old)
