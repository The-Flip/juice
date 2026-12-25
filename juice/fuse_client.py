"""The command line's side of `/api/v2/fuse-limits` (`juice fuse-limits`)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import aiohttp
import click

FIELDS = ("play_w", "margin", "idle_w", "steady_w")


def _watts(value: float | None) -> str:
    return "-" if value is None else f"{value:.0f}"


def _line(row: dict) -> str:
    limit = limit_of(row)
    return (
        f"fuse {_watts(limit)} W ({row['play_w']:g} x {row['margin']:g}), "
        f"idle {_watts(row['idle_w'])} W, steady {_watts(row['steady_w'])} W"
    )


def limit_of(row: dict) -> float:
    from juice.fuse import FuseLimits

    return FuseLimits(*(row[key] for key in FIELDS)).limit_w


class Client:
    def __init__(self, url: str, token: str) -> None:
        self.url = url.rstrip("/")
        self._token = token
        self._current: dict | None = None

    async def _request(self, method: str, body: dict | None) -> dict:
        async with (
            aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session,
            session.request(
                method,
                f"{self.url}/api/v2/fuse-limits",
                json=body,
                headers={"Authorization": f"Bearer {self._token}"},
                allow_redirects=False,  # the token is for this server only
            ) as resp,
        ):
            if resp.status != 200:
                raise click.ClickException(
                    f"{self.url} answered {resp.status}: {(await resp.text())[:300]}"
                )
            return await resp.json()

    def _call(self, method: str, body: dict | None = None) -> dict:
        try:
            return asyncio.run(self._request(method, body))
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise click.ClickException(f"cannot reach {self.url}: {type(exc).__name__}") from None

    @property
    def current(self) -> dict:
        if self._current is None:
            self._current = self._call("GET")
        return self._current

    def _by_asset(self) -> dict[str, dict]:
        return {row["asset_id"]: row for row in self.current["limits"]}

    def describe(self) -> str:
        lines = [
            f"{row['asset_id']}  {_line(row)}  set {row['set_at'][:10]}"
            + (f"  {row['note']}" if row["note"] else "")
            for row in self.current["limits"]
        ]
        if not self.current["watching"]:
            lines.append("The fuse watch is OFF (JUICE_FUSE_WATCH).")
        missing = [f"{g['name']} ({g['asset_id']})" for g in self.current["uncovered"]]
        lines.append(f"No limits, not watched: {', '.join(missing) or 'none'}")
        return "\n".join(lines)

    def changes(self, limits: Sequence[dict]) -> list[str]:
        """What setting `limits` would change, a line for each machine it does."""
        before = self._by_asset()
        lines = []
        for row in limits:
            old = before.get(row["asset_id"])
            if old is None:
                lines.append(f"{row['asset_id']}  new: {_line(row)}")
            elif any(old[key] != row[key] for key in FIELDS):
                lines.append(f"{row['asset_id']}  {_line(old)}\n   ->  {_line(row)}")
        return lines

    def revised(self, asset_ids: Sequence[str] | None, change: dict) -> list[dict]:
        """The current limits of these machines (None: all), with `change` made."""
        rows = self._by_asset()
        if unknown := [a for a in asset_ids or () if a not in rows]:
            raise click.ClickException(f"no limits yet for {', '.join(unknown)}: push them first")
        return [
            {"asset_id": a, **{key: rows[a][key] for key in FIELDS}, **change}
            for a in (rows if asset_ids is None else asset_ids)
        ]

    def put(self, limits: Sequence[dict], note: str | None) -> None:
        rows = [{key: row[key] for key in ("asset_id", *FIELDS)} for row in limits]
        self._current = self._call("PUT", {"limits": rows, "note": note})
