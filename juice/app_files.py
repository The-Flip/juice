"""The v2 web app (`app/`), served at /app/ beside v1.

`npm run build` in `app/` leaves the app in `app/dist`: an `index.html` and
content-named files under `assets/`. The Docker image builds it in a Node
stage and copies it to the same place, so this finds it the same way locally
and in production. Unbuilt (a plain checkout, the Python tests), /app/ isn't
there at all.

The app routes itself, so every address under /app/ that isn't a built file
answers with `index.html`: a deep link or a reload of `/app/m/M0021` works.
A missing file under `assets/` is a 404, not the page, so a tab still running
an old build fails to load a replaced script rather than being handed HTML.
"""

from __future__ import annotations

from pathlib import Path

from aiohttp import web

# app/dist beside the juice package: the repo locally, /app/app/dist in the image.
APP_DIST = Path(__file__).resolve().parent.parent / "app" / "dist"

# Named for their content by Vite, so a browser may keep them for good.
_KEEP = {"Cache-Control": "public, max-age=31536000, immutable"}
# The page names this build's files: always ask whether it changed.
_ASK = {"Cache-Control": "no-cache"}


def add_app_routes(app: web.Application, dist: Path) -> None:
    """Serve the built app at /app/, if it has been built."""
    root = dist.resolve()
    index = root / "index.html"
    if not index.is_file():
        return

    async def redirect(_request: web.Request) -> web.StreamResponse:
        raise web.HTTPMovedPermanently("/app/")

    async def serve(request: web.Request) -> web.StreamResponse:
        tail = request.match_info["tail"]
        wanted = (root / tail).resolve()
        if wanted != root and wanted.is_relative_to(root) and wanted.is_file():
            headers = _KEEP if wanted.is_relative_to(root / "assets") else _ASK
            return web.FileResponse(wanted, headers=headers)
        if tail.startswith("assets/") or not wanted.is_relative_to(root):
            raise web.HTTPNotFound()
        return web.FileResponse(index, headers=_ASK)

    app.router.add_get("/app", redirect)
    app.router.add_get("/app/{tail:.*}", serve)
