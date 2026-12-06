// The floor as the live stream last described it (app/CLAUDE.md "Data"):
// whether the stream is live, and each game's live fields. Components read
// it through the hooks below, each selecting only what it shows.
import { create } from 'zustand'
import { useShallow } from 'zustand/react/shallow'
import type { Status } from '@/domain/status'
import type { BulkOperation, CommandAccepted, CommandEvent, ReadingTick, Relabel, Unreachable } from '@/api/schema'
import type { Game } from '@/domain/games'
import { gamesNeedingAttention } from '@/domain/attention'
import { commandKey, hasEnded, type Heard, type TrackedCommand } from '@/domain/commands'
import { floorCounts, type FloorCounts } from '@/domain/counts'
import { hearMine, keptOperation, laterWord, type HeardOperation } from '@/domain/operations'
import { isOlder, laterRelabel, nothingMoreToSay, type HeardRelabel, type MapLine } from '@/domain/relabels'
import { applyTick, withLive, type LiveGames } from '@/domain/stream'

// How long "Turned off" stays: the status says it from then on.
const CONFIRMED_SHOWN_MS = 5_000
// Beyond the server's own timeout, for its timed_out frame to arrive first.
const GIVE_UP_GRACE_MS = 5_000

// One timer per game, or per outlet with no game (`commandKey`): the clearing
// of "Turned off", or the giving up on a command the stream has gone quiet
// about. Outside the state: nothing renders it.
const timers = new Map<string, ReturnType<typeof setTimeout>>()

function setTimer(key: string, ms: number, then: () => void) {
  clearTimeout(timers.get(key))
  timers.set(key, setTimeout(then, ms))
}

function clearTimers() {
  for (const timer of timers.values()) clearTimeout(timer)
  timers.clear()
}

/**
 * `connecting` until the first hello; `live` while frames arrive; `down` once
 * a connection has failed, until a new one says hello.
 */
export type Connection = 'connecting' | 'live' | 'down'

interface FloorStore {
  connection: Connection
  live: LiveGames
  /** When the last tick came: how old the live fields are once the stream is down. */
  lastTickAt: number | null
  /**
   * Each game's command, as last heard, by asset tag; and each command on an
   * outlet with no game, by `outletKey` (`commandKey` says which).
   */
  commands: Readonly<Record<string, Heard>>
  setConnection: (connection: Connection) => void
  takeTick: (tick: ReadingTick) => void
  clearLive: () => void
  /** A command frame from the stream. */
  takeCommand: (event: CommandEvent) => void
  /** The 202 to a press on a game or outlet (its `commandKey`): a command to follow, unless the stream already told of it. */
  takeAccepted: (key: string, accepted: CommandAccepted, actor: string | null) => void
  /** Puts a game's or outlet's command out of sight: a new press is about to say something. */
  dismissCommand: (key: string) => void
  /** The bulk run, as last heard, whoever started it. */
  operation: HeardOperation | null
  /**
   * The run this device started, until it is dismissed here: how it ended is
   * shown only on this device. Kept in localStorage, so a reload keeps it.
   */
  mine: HeardOperation | null
  /** Word of a run: a stream frame, or an answer to a start, stop or refusal. */
  takeOperation: (operation: BulkOperation) => void
  /** The answer to a start from this device: the run is this device's to follow. */
  startedHere: (operation: BulkOperation) => void
  /** A new connection said nothing is running: a run still under way here ended unheard. */
  noOperationRunning: () => void
  /** Puts away how this device's run ended. */
  dismissOperation: () => void
  /**
   * The floor's change of outlets (one runs at a time), as last heard,
   * whoever started it: running, or how it ended until it is dismissed here.
   */
  relabel: HeardRelabel | null
  /**
   * The change that started last of those heard, kept when it is dismissed:
   * late word of one that started before it is of a change that has ended.
   */
  newestRelabel: Relabel | null
  /** Word of a change: a stream frame, or the answer to sending one. */
  takeRelabel: (relabel: Relabel) => void
  /** A new connection said none is running: one still under way here ended unheard. */
  noRelabelRunning: () => void
  /** Puts away how a change ended, and how its floor map step went. */
  dismissRelabel: () => void
  /** How taking a change's game off the floor map as well went, by the change it followed. */
  relabelMaps: Readonly<Record<string, MapLine>>
  setRelabelMap: (relabelId: string, line: MapLine) => void
  /**
   * What juice can't reach (strips, or the collector), as the stream last
   * said: in its hello, then whole each time it changes. Empty for a visitor.
   */
  unreachable: readonly Unreachable[]
  /** How many times the stream has said it: a read begun before the last of them is older than what is held. */
  unreachableHeard: number
  /** The list from the stream (a hello, or a change). */
  takeUnreachable: (unreachable: readonly Unreachable[]) => void
  /** The list from a re-read begun when `unreachableHeard` was `heardBefore`: ignored if the stream has spoken since. */
  takeUnreachableRead: (unreachable: readonly Unreachable[], heardBefore: number) => void
  reset: () => void
}

const MINE_KEY = 'juice.operation.mine'

export const useFloor = create<FloorStore>()((set, get) => {
  function hear(key: string, command: TrackedCommand, timeoutMs: number) {
    const heard: Heard = { seen: 'command', command }
    set((state) => ({ commands: { ...state.commands, [key]: heard } }))
    const stillThisWord = () => get().commands[key] === heard
    if (command.phase === 'confirmed') {
      setTimer(key, CONFIRMED_SHOWN_MS, () => {
        if (stillThisWord()) get().dismissCommand(key)
      })
    } else if (!hasEnded(command.phase)) {
      // Missed frames would leave the buttons greyed out for good: once the
      // server itself would have given up, so does the page. It says it lost
      // track, not that the outlet didn't move, and keeps the time of the last
      // real word, so a read since then (which knows) wins over it.
      setTimer(key, timeoutMs + GIVE_UP_GRACE_MS, () => {
        if (stillThisWord()) hear(key, { ...command, phase: 'lost' }, 0)
      })
    } else {
      clearTimeout(timers.get(key))
    }
  }

  return {
    connection: 'connecting',
    live: {},
    lastTickAt: null,
    commands: {},
    operation: null,
    mine: loadMine(),
    unreachable: [],
    unreachableHeard: 0,
    takeUnreachable: (unreachable) => set((state) => ({ unreachable, unreachableHeard: state.unreachableHeard + 1 })),
    takeUnreachableRead: (unreachable, heardBefore) => {
      if (get().unreachableHeard === heardBefore) set({ unreachable })
    },
    setConnection: (connection) => set({ connection }),
    takeTick: (tick) => set((state) => ({ live: applyTick(state.live, tick), lastTickAt: Date.now() })),
    clearLive: () => set({ live: {} }),
    takeCommand: (event) => {
      const { command_id, kind, phase, attempt, actor, error } = event
      hear(commandKey(event), { command_id, kind, phase, attempt, actor, error, heardAt: Date.now() }, event.timeout_ms)
    },
    takeAccepted: (key, accepted, actor) => {
      // Already heard of, or already shown ending and put away: the stream is ahead of this answer.
      const heard = get().commands[key]
      const known = heard?.seen === 'command' ? heard.command.command_id : heard?.commandId
      if (known === accepted.command_id) return
      const { command_id, kind, timeout_ms } = accepted
      hear(key, { command_id, kind, phase: 'accepted', attempt: 1, actor, error: null, heardAt: Date.now() }, timeout_ms)
    },
    dismissCommand: (key) => {
      clearTimeout(timers.get(key))
      set((state) => {
        const heard = state.commands[key]
        const commandId = heard?.seen === 'command' ? heard.command.command_id : (heard?.commandId ?? null)
        return { commands: { ...state.commands, [key]: { seen: 'dismissed', at: Date.now(), commandId } } }
      })
    },
    takeOperation: (word) => {
      const operation = laterWord(get().operation, word)
      if (operation) set({ operation: { heard: 'live', operation } })
      const mine = hearMine(get().mine, word)
      if (mine !== get().mine) set({ mine })
    },
    startedHere: (word) => {
      get().takeOperation(word)
      // The stream may have told of it first: start from whichever is further on.
      const held = get().operation
      set({ mine: held?.operation.operation_id === word.operation_id ? held : { heard: 'live', operation: word } })
    },
    noOperationRunning: () => {
      const lost = (held: HeardOperation | null) =>
        held?.heard === 'live' && held.operation.state === 'running' ? { heard: 'lost' as const, operation: held.operation } : held
      set({ operation: lost(get().operation), mine: lost(get().mine) })
    },
    dismissOperation: () => set({ mine: null }),
    relabel: null,
    newestRelabel: null,
    takeRelabel: (word) => {
      const newest = get().newestRelabel
      if (newest && newest.relabel_id !== word.relabel_id && isOlder(word, newest)) return
      const relabel = laterRelabel(get().relabel, word)
      if (relabel) set({ relabel: { heard: 'live', relabel }, newestRelabel: word })
    },
    noRelabelRunning: () => {
      const held = get().relabel
      if (held?.heard === 'live' && held.relabel.state === 'running') set({ relabel: { heard: 'lost', relabel: held.relabel } })
    },
    dismissRelabel: () => set({ relabel: null, relabelMaps: {} }),
    relabelMaps: {},
    setRelabelMap: (relabelId, line) => set((state) => ({ relabelMaps: { ...state.relabelMaps, [relabelId]: line } })),
    // As a fresh page would start: what this device started is still its own.
    reset: () => {
      clearTimers()
      set({ connection: 'connecting', live: {}, lastTickAt: null, commands: {}, operation: null, mine: loadMine(), relabel: null, newestRelabel: null, relabelMaps: {}, unreachable: [], unreachableHeard: 0 })
    },
  }
})

/** A game as it is now (`withLive`): redrawn when its own live fields change, not on every tick. */
export function useGameNow(read: Game): Game {
  return withLive(read, useFloor((state) => state.live[read.asset_id]))
}

/**
 * An outlet as it is now: its game's status and draw as the stream last said,
 * else as read. An outlet with no game is as read: ticks are per game.
 */
export function useOutletNow(outlet: { machine: { asset_id: string } | null; status: Status; draw_watts: number | null }): {
  status: Status
  draw_watts: number | null
} {
  const assetId = outlet.machine?.asset_id ?? null
  const live = useFloor(useShallow((state) => {
    const tick = assetId === null ? undefined : state.live[assetId]
    return tick ? { status: tick.status, draw_watts: tick.draw_watts } : null
  }))
  return live ?? { status: outlet.status, draw_watts: outlet.draw_watts }
}

export function useConnection(): Connection {
  return useFloor((state) => state.connection)
}

/**
 * While the stream is down, when the last tick came (or null if none did);
 * null while it may be live. Steady while live, so it redraws nothing per tick.
 */
export function useLastTickWhileDown(): number | null {
  return useFloor((state) => (state.connection === 'down' ? state.lastTickAt : null))
}

/** The run this device started, as it was last kept; null if none, or unreadable. */
function loadMine(): HeardOperation | null {
  try {
    const kept = localStorage.getItem(MINE_KEY)
    return kept ? keptOperation(JSON.parse(kept)) : null
  } catch (error) {
    // Unreadable is as good as nothing kept: the run is on the stream anyway.
    console.warn('could not read the kept operation', error)
    return null
  }
}

useFloor.subscribe((state, previous) => {
  if (state.mine === previous.mine) return
  if (state.mine) localStorage.setItem(MINE_KEY, JSON.stringify(state.mine))
  else localStorage.removeItem(MINE_KEY)
})

/** What this client last heard of a game's command (by asset tag), or an outlet's (`outletKey`), or null if nothing. */
export function useHeardCommand(key: string): Heard | null {
  return useFloor((state) => state.commands[key] ?? null)
}

/** The bulk run as last heard, whoever started it. */
export function useHeardOperation(): HeardOperation | null {
  return useFloor((state) => state.operation)
}

/**
 * Every game's status as the stream last said, by asset tag: for sorting
 * a list by status. Changes only when a status does, not on every tick; and
 * not at all unless `wanted`, so a list in another order isn't redrawn whole
 * for a change one row shows by itself.
 */
export function useLiveStatuses(wanted: boolean): Readonly<Record<string, Status>> {
  return useFloor(
    useShallow((state) =>
      wanted ? Object.fromEntries(Object.entries(state.live).map(([id, live]) => [id, live.status])) : NO_STATUSES,
    ),
  )
}

const NO_STATUSES: Readonly<Record<string, Status>> = {}

/** The run this device started, until dismissed here. */
export function useMyOperation(): HeardOperation | null {
  return useFloor((state) => state.mine)
}

/** What juice can't reach, as the stream last said. */
export function useUnreachable(): readonly Unreachable[] {
  return useFloor((state) => state.unreachable)
}

/**
 * The games that need someone, in order (`gamesNeedingAttention`): the list
 * changes only when a game joins it, leaves it or moves in it, not on every tick.
 */
export function useGamesNeedingAttention(games: readonly Game[], readAt: number): string[] {
  return useFloor(useShallow((state) => gamesNeedingAttention(games, state.live, state.commands, readAt)))
}

/** The floor's headline counts (`floorCounts`), redrawn only when one of them changes. */
export function useFloorCounts(games: readonly Game[], readAt: number): FloorCounts {
  return useFloor(useShallow((state) => floorCounts(games, state.live, state.commands, readAt)))
}

/** The floor's change of outlets, as last heard. */
export function useHeardRelabel(): HeardRelabel | null {
  return useFloor((state) => state.relabel)
}

/** How the floor map step after the change `relabelId` went, if it has one. */
export function useRelabelMapLine(relabelId: string | null): MapLine | null {
  return useFloor((state) => (relabelId === null ? null : (state.relabelMaps[relabelId] ?? null)))
}

/**
 * The change `started` once it has ended, or once track of it is lost: the
 * stream found none running, or told of a change since (one runs at a time,
 * so this one ended unheard). For what follows a change (taking the game off
 * the floor map), from the press that sent it rather than from an effect on
 * live state.
 */
export function untilRelabelEnds(started: Relabel): Promise<HeardRelabel> {
  return new Promise((resolve) => {
    let last = started
    const settled = ({ relabel: held, newestRelabel: newest }: FloorStore): HeardRelabel | null => {
      if (held?.relabel.relabel_id === started.relabel_id) {
        last = held.relabel
        return held.heard === 'lost' || held.relabel.state !== 'running' ? held : null
      }
      // Another change has been heard of since (it may be dismissed by now).
      if (newest && newest.relabel_id !== started.relabel_id && !isOlder(newest, started)) return { heard: 'lost', relabel: last }
      return null
    }
    const now = settled(useFloor.getState())
    if (now) return resolve(now)
    const stop = useFloor.subscribe((state) => {
      const ended = settled(state)
      if (!ended) return
      stop()
      resolve(ended)
    })
  })
}

/**
 * Puts away the change `relabelId` when a sheet that showed how it ended is
 * closed: it needn't be said again on the page, unless there is still more
 * to say (the floor map step after it, still going or gone wrong).
 */
export function dismissSeenRelabel(relabelId: string | null) {
  const { relabel: heard, relabelMaps, dismissRelabel } = useFloor.getState()
  if (relabelId === null || heard?.relabel.relabel_id !== relabelId) return
  if (nothingMoreToSay(heard, relabelMaps[relabelId] ?? null)) dismissRelabel()
}
