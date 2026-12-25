"""Cloud-free juice server for the Playwright e2e harness.

Reuses the real app (``create_app``/``start_server``) against a seeded fixture
DuckDB, with ``FloorState`` hydrated from the DB — no tap, no devices.
The dev-auth shim gives the real logged-out → one-click ``/login`` → ``/logout``
flow. Playwright's ``webServer`` launches this and waits for the port.

    uv run python -m tests.e2e.serve --port 8099 [--db path.duckdb] [--interactive]

With no ``--db`` it seeds a fresh fixture into a temp file. By default it's
read-only (charts, tooltips, nav, auth). ``--interactive`` adds fake plug objects
and a live readings tick so the power-control and SSE flows work without a cloud.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import tempfile
from collections import deque
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

from juice import fuse_watch
from juice.collector_tap import TapCommandFailedError, hydrate_assignments, update_buffer
from juice.floor_state import FloorState
from juice.outlet_labels import LABEL_MAX
from juice.readings import PlugReading
from juice.server import BUFFER_SIZE, seed_buffers, start_server, track_status
from juice.state import OFF_WATTS, Calibration
from juice.store import Store
from tests.e2e.seed import FLIPFIX_ROSTER, STRIPS, seed_fixture_db, strip_device_id

log = logging.getLogger(__name__)


def _load_calibrations(state: FloorState, store: Store) -> None:
    """Populate ``state.calibrations`` (plug_id → Calibration) from the DB.

    ``hydrate_assignments`` doesn't carry calibrations (the cloud refresh path
    normally does), but the dashboard's live state band (OFF/ATTRACT/PLAYING)
    needs them per plug — without this every tile shows an unclassified state.
    """
    rows = store._conn.execute(  # noqa: SLF001 — fixture harness, DB read only
        "SELECT a.plug_id, c.idle_max_rsd, c.play_min_rsd "
        "FROM assignments a JOIN calibrations c ON c.machine_id = a.machine_id "
        "WHERE a.assigned_until IS NULL"
    ).fetchall()
    for plug_id, idle_max, play_min in rows:
        state.calibrations[plug_id] = Calibration(idle_max_rsd=idle_max, play_min_rsd=play_min)


def _snapshot_plug_readings(state: FloorState, store: Store) -> None:
    """Fill ``state.plug_readings`` with each plug's latest stored reading.

    Without a tap there are no live frames, so the dashboard's current-power
    numbers and on/off dots would be blank. This one-shot snapshot from the DB
    makes the tiles look alive (static); live ticking is the Phase 2 work.
    """
    for plug_id in state.plugs:
        row = store._conn.execute(  # noqa: SLF001 — fixture harness, DB read only
            "SELECT watts, voltage, amps, total_kwh, child_id, alias, ts "
            "FROM readings JOIN plugs USING (plug_id) "
            "WHERE plug_id = ? ORDER BY ts DESC LIMIT 1",
            [plug_id],
        ).fetchone()
        if row is None:
            continue
        watts, voltage, amps, total_kwh, child_id, alias, reading_ts = row
        # A static fixture has no real relay state, so we proxy is_on from draw:
        # NULL watts (a no-emeter plug's "on" row) → on, 0 → off, else drawing → on.
        # This is the drawing-as-relay fallback (cf. the "drawing != on" convention);
        # fine here because there is no live relay to read.
        is_on = watts is None or watts >= OFF_WATTS
        reading = PlugReading(
            child_id=child_id,
            alias=alias,
            is_on=is_on,
            watts=watts,
            voltage=voltage,
            amps=amps,
            total_kwh=total_kwh,
        )
        state.plug_readings[plug_id] = reading
        # Without this, status_since is empty and every problem reports a null
        # duration — so a UI that de-emphasises freshly-changed problems would
        # hide the fixture's problems entirely.
        if reading_ts.tzinfo is None:
            reading_ts = reading_ts.replace(tzinfo=UTC)
        track_status(
            state,
            plug_id,
            reading,
            has_emeter=state.plug_has_emeter.get(plug_id, True),
            offline=False,
            now=reading_ts,
        )


@dataclass(frozen=True)
class Problems:
    """Which games the fixture shows in trouble, by asset id, and which strip
    it cannot reach, by device id."""

    no_draw: tuple[str, ...]
    unreachable_device: str
    abandoned: str


def _strip_named(name: str) -> str:
    index = next((i for i, (n, _k, _o) in enumerate(STRIPS) if n == name), None)
    if index is None:
        raise ValueError(f"the fixture has no strip named {name!r} (tests/e2e/seed.py, STRIPS)")
    return strip_device_id(index)


# Two drawing nothing, so a spec can tell "the Problems section renders a list"
# from "it renders one thing". Lightning draws ~7 W in production as it is;
# the unreachable strip holds six games, one of them a "The" name on outlet 1;
# Comet is on outlet 3 of a strip juice can reach.
FIXTURE_PROBLEMS = Problems(
    no_draw=("M0013", "M0019"),  # Blackout, Lightning
    unreachable_device=_strip_named("History of Pinball"),
    abandoned="M0021",  # Comet
)

# An abandoned game needs a calibration that admits the possibility: with
# idle_max_rsd=None the classifier can never return ABANDONED at all.
_ABANDONED_CALIBRATION = Calibration(idle_max_rsd=5.0, play_min_rsd=50.0)


def inject_problem_states(state: FloorState, problems: Problems = FIXTURE_PROBLEMS) -> None:
    """Push a few machines into the states the Problems section exists to show.

    The seeded fixture is uniformly healthy — `_snapshot_plug_readings` proxies
    `is_on` from draw, so no plug can be relay-on-with-no-draw, and nothing ever
    lands in `offline_since`. A floor view whose headline feature filters on
    status would therefore render an empty panel, and any spec asserting on it
    would pass vacuously.

    Injects `problems`:
      * its `no_draw` games relay-on but drawing ~0 W  -> `no_draw`
      * its device marked unreachable                  -> `unreachable`
      * its `abandoned` game mid-game, player absent   -> `abandoned`

    Idempotent: re-running injects the same set rather than cascading more
    machines into problem states. A game not on the floor is skipped.
    """
    plug_of = {asset_id: plug_id for plug_id, (_n, asset_id, _y) in state.assignments.items()}

    # Backdate the injected states. A problem that just appeared is
    # indistinguishable from a machine still starting up, so a fixture whose
    # problems are all zero-seconds-old would exercise the suppression path
    # rather than the panel it is meant to populate.
    started = datetime.now(UTC) - timedelta(minutes=8)

    # --- no_draw: relay stays energized, the load disappears -----------------
    for asset_id in problems.no_draw:
        plug_id = plug_of.get(asset_id)
        reading = state.plug_readings.get(plug_id) if plug_id is not None else None
        if plug_id is None or reading is None:
            continue
        state.plug_readings[plug_id] = replace(reading, is_on=True, watts=0.0, amps=0.0)
        state.status_since[plug_id] = ("no_draw", started)

    # --- unreachable: a whole device stops answering -------------------------
    device_plugs = [p for p, info in state.plugs.items() if info[0] == problems.unreachable_device]
    if device_plugs:
        state.offline_since.setdefault(problems.unreachable_device, started)
        for plug_id in device_plugs:
            state.status_since[plug_id] = ("unreachable", started)

    # --- abandoned: a game in progress whose player walked away --------------
    # Ultra-stable draw is the signature: a real game swings as solenoids fire.
    plug_id = plug_of.get(problems.abandoned)
    if plug_id is not None:
        state.calibrations[plug_id] = _ABANDONED_CALIBRATION
        state.watt_buffers[plug_id] = deque([220.0] * 120, maxlen=BUFFER_SIZE)
        reading = state.plug_readings.get(plug_id)
        if reading is not None:
            state.plug_readings[plug_id] = replace(reading, is_on=True, watts=220.0)


class _FakePlug:
    """A duck-typed `Controllable` (Plug | _SelfPlug) for interactive e2e mode.

    `turn_on`/`turn_off` flip an in-memory relay and update `state.plug_readings`
    immediately, so the next readings tick (and any `/api/machines` fetch) reflects
    the change — standing in for a real Kasa plug with no tap. The power-control
    handlers only ever call `turn_on`/`turn_off` and read `.alias`, so this is a
    faithful stand-in.

    Fidelity caveat: this bypasses the real path, where tap sends a live frame
    the moment a command moves a relay and the projection refreshes
    plug_readings from it. `_readings_ticker` offers the relay to the command
    registry once a second instead, so commands settle; the real projection's
    reconciliation stays covered by the collector_tap tests.
    """

    def __init__(
        self,
        state: FloorState,
        plug_id: int,
        child_id: str,
        alias: str,
        has_emeter: bool,
        on_watts: float | None,
    ) -> None:
        self._state = state
        self._plug_id = plug_id
        self._child_id = child_id
        self.alias = alias
        self._has_emeter = has_emeter
        self._on_watts = on_watts  # nominal draw when on (None for no-emeter)

    async def turn_on(self) -> None:
        self._set(on=True)

    async def turn_off(self) -> None:
        self._set(on=False)

    async def set_alias(self, alias: str) -> None:
        """Take a label as tap's strip would; juice applies it on the ok
        (`collector_tap.apply_label`), as it does a real tap's."""
        if len(alias.encode()) > LABEL_MAX:
            raise TapCommandFailedError(
                "TapError: label refused: err_code -41 (string is too long)"
            )
        self.alias = alias

    def _set(self, *, on: bool) -> None:
        watts = (self._on_watts if on else 0.0) if self._has_emeter else None
        self._state.plug_readings[self._plug_id] = PlugReading(
            child_id=self._child_id,
            alias=self.alias,
            is_on=on,
            watts=watts,
            voltage=120.0 if self._has_emeter else None,
            amps=(watts / 120.0) if (self._has_emeter and watts) else None,
            total_kwh=0.0 if self._has_emeter else None,
        )
        if self._has_emeter and watts is not None:
            update_buffer(self._state, self._plug_id, watts)
        # Start the new status's duration, as `cache_reading` does with each
        # reading tap sends; otherwise a reboot reads "Off for 10 h".
        track_status(
            self._state,
            self._plug_id,
            self._state.plug_readings[self._plug_id],
            has_emeter=self._has_emeter,
            offline=self._state.plugs[self._plug_id][0] in self._state.offline_since,
            now=datetime.now(UTC),
        )


def _install_fake_devices(state: FloorState) -> None:
    """Register a `_FakePlug` per plug so power-control handlers can act on them.

    The nominal "on" draw is the plug's current snapshot watts (or a default), so
    toggling off→on restores a realistic load.
    """
    for plug_id, (_device_id, child_id, alias) in state.plugs.items():
        has_emeter = state.plug_has_emeter.get(plug_id, True)
        reading = state.plug_readings.get(plug_id)
        on_watts: float | None = None
        if has_emeter:
            on_watts = (
                reading.watts
                if reading is not None and reading.watts and reading.watts > OFF_WATTS
                else 120.0
            )
        state.plug_objects[plug_id] = _FakePlug(
            state, plug_id, child_id, alias, has_emeter, on_watts
        )


def _lay_on_years(state: FloorState) -> None:
    """Each machine's year, as production has it from the FlipFix roster.
    The fixture has no FlipFix, and the store doesn't keep years."""
    for plug_id, (name, asset_id, _year) in list(state.assignments.items()):
        roster = FLIPFIX_ROSTER.get(asset_id)
        state.assignments[plug_id] = (name, asset_id, roster[1] if roster else None)


def _lay_on_flipfix_roster(state: FloorState) -> None:
    """The FlipFix roster production refreshes every minute: the games on
    outlets, the games on the floor map juice has no outlet for, and the
    games in the workshop or storage."""
    state.flipfix_machines = {  # type: ignore[assignment]
        asset_id: {"name": name, "year": year, "short_name": short_name}
        for asset_id, (name, year, short_name) in FLIPFIX_ROSTER.items()
    }


def _lay_on_kasa_names(state: FloorState) -> None:
    """What the Kasa app calls each strip, as tap's roster would say: most
    strips have one, the last two (and the plugs of their own) don't, so a
    screen shows both cases."""
    for i, (_name, kasa_name, _outlets) in enumerate(STRIPS):
        if kasa_name is not None:
            state.strip_aliases[strip_device_id(i)] = kasa_name


async def _readings_ticker(state: FloorState) -> None:
    """Stand in for the live projection's ~1 Hz SSE publish so live tiles/sparklines update
    and the power-control pending state reconciles. Reuses the real snapshot+publish
    so the event shape can't drift from production."""
    from juice.floor_state import publish
    from juice.server import _readings_snapshot

    while True:
        await asyncio.sleep(1.0)
        # Offer each relay to the command registry, as the live projection's
        # `cache_reading` does with every reading tap sends, so a command
        # settles `confirmed` (and a reboot sees its off leg) rather than
        # timing out. Before the subscriber check: a command must settle
        # whether or not a page is watching.
        now = datetime.now(UTC)
        for plug_id, reading in list(state.plug_readings.items()):
            state.commands.reconcile(plug_id, relay_on=reading.is_on, reading_ts=now)
        # And settle what never confirmed as `timed_out`, as the live loop's
        # sweep does, so the page hears the server give up rather than guess.
        state.commands.sweep()
        if not state.event_subscribers:
            continue
        try:
            publish(state, {"type": "readings", "machines": _readings_snapshot(state)})
        except Exception:  # noqa: BLE001 — keep the tick loop alive; a dead loop
            # would surface only as a confusing spec timeout, so log loudly instead.
            log.exception("e2e readings tick failed")


async def _run(
    db_path: str,
    host: str,
    port: int,
    interactive: bool,
    with_problems: bool,
    ingest_token: str | None = None,
    tap: bool = False,
) -> None:
    with Store(db_path) as store:
        state = FloorState()
        hydrate_assignments(state, store)  # plugs/assignments/strips/circuits/locks from DB
        _lay_on_years(state)  # what FlipFix's roster would say
        _lay_on_flipfix_roster(state)  # names for the floor map, incl. games juice can't control
        _lay_on_kasa_names(state)  # what the Kasa app calls the strips, as tap would say
        _load_calibrations(state, store)  # per-plug calibrations for the live state band
        seed_buffers(state, store)  # sparkline ring buffers from recent readings
        _snapshot_plug_readings(state, store)  # current power/on-off for the tiles
        if with_problems:
            inject_problem_states(state)  # no_draw / unreachable / abandoned to render
        ticker: asyncio.Task | None = None
        if interactive:
            _install_fake_devices(state)  # fake plug objects for power control
            ticker = asyncio.create_task(_readings_ticker(state))  # live SSE ticks
        tap_devices = tap_live = tap_control = None
        if tap:
            # The same three seams `juice serve` installs (`juice/cli.py::_serve`):
            # the roster frame assigns, the live
            # frame drives the tiles, the 1 Hz loop notices devices that have
            # gone quiet, and power buttons send `command` frames back down the
            # socket. No FlipFix and no housekeeping loop here -- the fixture's
            # assignments come from the seeded DB -- and nothing fakes a
            # reading: the only source is a real tap on the socket
            # (`tests/e2e/replay.py --controllable` is one). Overload stays
            # in shadow: a fixture must never try to switch anything off.
            from juice.collector_tap import (
                LiveProjector,
                TapControl,
                live_loop,
                roster_projection,
            )

            state.overload_mode = "shadow"
            tap_control = TapControl()
            tap_devices = roster_projection(state, store, tap_control)
            tap_live = LiveProjector(state, store, reported=tap_control.reported_devices)
            fuse_watch.configure(state, store)
            ticker = asyncio.create_task(live_loop(tap_live))
        runner = await start_server(
            state,
            store,
            host,
            port,
            dev_auth=True,
            ingest_token=ingest_token,
            tap_devices=tap_devices,
            tap_live=tap_live,
            tap_control=tap_control,
        )
        mode = "interactive" if interactive else "read-only"
        if with_problems:
            mode += " +problems"
        if tap:
            mode += " +tap"
        print(f"e2e server ready ({mode}) at http://{host}:{port}/  (db={db_path})", flush=True)
        try:
            await asyncio.Event().wait()  # serve until cancelled / killed
        finally:
            if ticker is not None:
                ticker.cancel()
            if tap_live is not None:
                # Let an in-flight frame finish before the store closes under it.
                await tap_live.settle()
                tap_live.close()
            await runner.cleanup()


def main() -> None:
    ap = argparse.ArgumentParser(description="Cloud-free juice server for e2e tests")
    ap.add_argument("--port", type=int, default=8099)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--db", default=None, help="Fixture DB; seeded into a temp file if omitted.")
    ap.add_argument(
        "--log-level",
        default="INFO",
        help="Root log level. The harness is otherwise silent, which hides "
        "everything the server logs -- including the whole ingest path.",
    )
    ap.add_argument(
        "--ingest-token",
        default=None,
        help="Enable the tap ingest WebSocket at /api/v2/ingest with this token. "
        "Omitted leaves the route unregistered, as in production.",
    )
    ap.add_argument(
        "--interactive",
        action="store_true",
        help="Install fake plug objects + a live readings tick so power-control "
        "and SSE flows work (Phase 2). Default is read-only.",
    )
    ap.add_argument(
        "--with-problems",
        action="store_true",
        help="Inject no_draw / unreachable / abandoned machines so the floor "
        "view's Problems section has something to render. The seeded fixture is "
        "uniformly healthy, so specs asserting on problems pass vacuously without this.",
    )
    ap.add_argument(
        "--tap",
        action="store_true",
        help="Wire the roster and live projections to /api/v2/ingest so a real tap "
        "(or tests/e2e/replay.py --mode live) drives the dashboard, as `juice serve` "
        "does. Requires --ingest-token; excludes --interactive and --with-problems, "
        "whose fakes the first live frame would overwrite.",
    )
    args = ap.parse_args()
    if args.tap:
        if not args.ingest_token:
            ap.error("--tap needs --ingest-token: there is no other way in")
        if args.interactive or args.with_problems:
            ap.error("--tap replaces the fakes --interactive/--with-problems install")

    # Without this the harness emits nothing but its own prints, so every log
    # the server writes -- the entire ingest path included -- goes nowhere.
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    db_path = args.db
    if db_path is None:
        db_path = str(Path(tempfile.gettempdir()) / "juice-e2e-fixture.duckdb")
        print(f"seeding fixture → {db_path}", flush=True)
        seed_fixture_db(db_path)  # idempotent: removes any existing file first

    try:
        asyncio.run(
            _run(
                db_path,
                args.host,
                args.port,
                args.interactive,
                args.with_problems,
                args.ingest_token,
                args.tap,
            )
        )
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
