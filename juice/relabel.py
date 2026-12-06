"""Writing a relabel's Kasa labels, one after another, in the background.

`juice.outlet_labels` decides what to write; `juice.api.v2.relabel` refuses
what it can up front and starts this. Each write goes through the outlet's
plug object (`TapPlug.set_alias`) with the power commands' retry rule
(`call_with_retry`: silence is retried, a refusal is not), and on tap's ok
juice applies the label itself (`collector_tap.apply_label`), so the change
shows without waiting for tap's roster. The first write that fails ends the
relabel; nothing after it is sent, which is why a move clears the old outlet
first.

A `relabel` frame with the whole relabel goes out as it starts, as each write
is sent (which also shows the one before it done) and as it ends; each
write leaves a `power_events` row (`assign` / `unassign` / `label`, the relabel's id as
its `operation_id`, the label written as its `message`).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from typing import Any

from juice.control import call_with_retry
from juice.floor_state import FloorState, Relabel, publish
from juice.readings import outlet_number
from juice.store import Store

log = logging.getLogger(__name__)

# As many tries as a power command gets (`server.handle_power`).
MAX_ATTEMPTS = 6


def relabel_view(state: FloorState, relabel: Relabel) -> dict[str, Any]:
    """A relabel as /api/v2 sends it (`wire.Relabel`)."""
    return {
        "relabel_id": relabel.id,
        "kind": relabel.kind,
        "state": relabel.state,
        "asset_id": relabel.asset_id,
        "name": relabel.name,
        "plug_id": relabel.plug_id,
        "shortened": relabel.shortened,
        "started_at": relabel.started_at.isoformat(),
        "started_by": relabel.started_by,
        "writes": [
            {
                **where(state, step.plug_id),
                "before": step.before,
                "after": step.after,
                "action": step.action,
                "phase": step.phase,
                "error": step.error,
            }
            for step in relabel.steps
        ],
    }


def where(state: FloorState, plug_id: int) -> dict[str, Any]:
    device_id, child_id, _alias = state.plugs[plug_id]
    return {"plug_id": plug_id, "device_id": device_id, "outlet": outlet_number(child_id)}


def running_relabel(state: FloorState) -> dict[str, Any] | None:
    relabel = state.current_relabel
    return relabel_view(state, relabel) if relabel is not None and relabel.running else None


def _publish(state: FloorState, relabel: Relabel) -> None:
    publish(state, {"type": "relabel", "relabel": relabel_view(state, relabel)})


async def run_relabel(
    state: FloorState,
    store: Store,
    relabel: Relabel,
    *,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> None:
    """Write each label in turn; stop at the first that fails."""
    try:
        await _run(state, store, relabel, now)
    except Exception:
        # A bug, not a strip: still end the relabel, or the floor's one slot
        # stays taken until a restart.
        log.exception("relabel %s: stopped by an error", relabel.id[:8])
        _end(relabel, "an error in juice stopped it")
    _publish(state, relabel)


async def _run(state: FloorState, store: Store, relabel: Relabel, now) -> None:
    # Here, not at the top: the collector imports the v2 package, whose routes import this.
    from juice.collector_tap import apply_label

    for step in relabel.steps:
        step.phase = "pending"
        _publish(state, relabel)
        plug = state.plug_objects.get(step.plug_id)
        try:
            if plug is None or not hasattr(plug, "set_alias"):
                raise RuntimeError("this outlet cannot be relabelled right now")
            await call_with_retry(partial(plug.set_alias, step.after), max_attempts=MAX_ATTEMPTS)
        except Exception as exc:
            log.warning(
                "relabel %s: outlet %d not labelled %r: %s",
                relabel.id[:8],
                step.plug_id,
                step.after,
                exc,
            )
            _end(relabel, str(exc) or type(exc).__name__)
            _audit(store, relabel, step, now(), "error")
            return
        applied_at = now()
        try:
            apply_label(state, store, step.plug_id, step.after, applied_at)
        except Exception as exc:
            # The strip has the label; juice could not record what it means.
            # Say so, and send nothing more: a move would otherwise go on to
            # label a second outlet with a game juice still has on the first.
            log.exception(
                "relabel %s: outlet %d labelled but not recorded", relabel.id[:8], step.plug_id
            )
            _end(relabel, f"the strip took the label, but juice couldn't record it: {exc}")
            _audit(store, relabel, step, now(), "error")
            return
        step.phase = "done"
        _audit(store, relabel, step, applied_at, "ok")
        log.info(
            "relabel %s: outlet %d labelled %r by %s",
            relabel.id[:8],
            step.plug_id,
            step.after,
            relabel.started_by,
        )
    relabel.state = "done"


def _end(relabel: Relabel, error: str) -> None:
    """The step being written failed with `error`; nothing after it is sent."""
    failed = False
    for step in relabel.steps:
        if step.phase == "pending":
            step.phase, step.error, failed = "failed", error, True
        elif step.phase == "waiting":
            step.phase = "not_sent"
    if not failed:
        # Failed between steps: there is no write to blame.
        log.warning("relabel %s ended with no write pending: %s", relabel.id[:8], error)
    relabel.state = "failed"


def _audit(store: Store, relabel: Relabel, step, ts: datetime, result: str) -> None:
    """The write's row, naming the relabel's game rather than whatever the
    outlet held then: an `assign` that failed left it holding nothing, and
    the game's page must still say so. A naming has no game."""
    if relabel.asset_id is not None:
        store.ensure_machine(relabel.asset_id, relabel.name or relabel.asset_id)
    store.record_power_event(
        ts,
        step.plug_id,
        step.action,
        "individual",
        relabel.started_by,
        result,
        operation_id=relabel.id,
        error=step.error,
        message=step.after,
        asset_id=relabel.asset_id,
    )
