// The floor as the live stream last described it (app/CLAUDE.md "Data"):
// whether the stream is live, and each machine's live fields. Components read
// it through the hooks below, each selecting only what it shows.
import { create } from 'zustand'
import type { CommandAccepted, CommandEvent, ReadingTick, TickMachine } from '@/api/schema'
import { hasEnded, type Heard, type TrackedCommand } from '@/domain/commands'
import { applyTick, type LiveMachines } from '@/domain/stream'

// How long "Turned off" stays: the status says it from then on.
const CONFIRMED_SHOWN_MS = 5_000
// Beyond the server's own timeout, for its timed_out frame to arrive first.
const GIVE_UP_GRACE_MS = 5_000

// One timer per machine: the clearing of "Turned off", or the giving up on a
// command the stream has gone quiet about. Outside the state: nothing renders it.
const timers = new Map<string, ReturnType<typeof setTimeout>>()

function setTimer(assetId: string, ms: number, then: () => void) {
  clearTimeout(timers.get(assetId))
  timers.set(assetId, setTimeout(then, ms))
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
  live: LiveMachines
  /** When the last tick came: how old the live fields are once the stream is down. */
  lastTickAt: number | null
  /** Each machine's command, as last heard, by asset tag. */
  commands: Readonly<Record<string, Heard>>
  setConnection: (connection: Connection) => void
  takeTick: (tick: ReadingTick) => void
  clearLive: () => void
  /** A command frame from the stream. */
  takeCommand: (event: CommandEvent) => void
  /** The 202 to a press: a command to follow, unless the stream already told of it. */
  takeAccepted: (assetId: string, accepted: CommandAccepted, actor: string | null) => void
  /** Puts a machine's command out of sight: a new press is about to say something. */
  dismissCommand: (assetId: string) => void
  reset: () => void
}

export const useFloor = create<FloorStore>()((set, get) => {
  function hear(assetId: string, command: TrackedCommand, timeoutMs: number) {
    const heard: Heard = { seen: 'command', command }
    set((state) => ({ commands: { ...state.commands, [assetId]: heard } }))
    const stillThisWord = () => get().commands[assetId] === heard
    if (command.phase === 'confirmed') {
      setTimer(assetId, CONFIRMED_SHOWN_MS, () => {
        if (stillThisWord()) get().dismissCommand(assetId)
      })
    } else if (!hasEnded(command.phase)) {
      // Missed frames would leave the buttons greyed out for good: once the
      // server itself would have given up, so does the page. It says it lost
      // track, not that the outlet didn't move, and keeps the time of the last
      // real word, so a read since then (which knows) wins over it.
      setTimer(assetId, timeoutMs + GIVE_UP_GRACE_MS, () => {
        if (stillThisWord()) hear(assetId, { ...command, phase: 'lost' }, 0)
      })
    } else {
      clearTimeout(timers.get(assetId))
    }
  }

  return {
    connection: 'connecting',
    live: {},
    lastTickAt: null,
    commands: {},
    setConnection: (connection) => set({ connection }),
    takeTick: (tick) => set((state) => ({ live: applyTick(state.live, tick), lastTickAt: Date.now() })),
    clearLive: () => set({ live: {} }),
    takeCommand: (event) => {
      // A command on an outlet no machine is on: nothing on screen to update.
      if (event.asset_id === null) return
      const { command_id, kind, phase, attempt, actor, error } = event
      hear(event.asset_id, { command_id, kind, phase, attempt, actor, error, heardAt: Date.now() }, event.timeout_ms)
    },
    takeAccepted: (assetId, accepted, actor) => {
      const heard = get().commands[assetId]
      if (heard?.seen === 'command' && heard.command.command_id === accepted.command_id) return
      const { command_id, kind, timeout_ms } = accepted
      hear(assetId, { command_id, kind, phase: 'accepted', attempt: 1, actor, error: null, heardAt: Date.now() }, timeout_ms)
    },
    dismissCommand: (assetId) => {
      clearTimeout(timers.get(assetId))
      set((state) => ({ commands: { ...state.commands, [assetId]: { seen: 'dismissed', at: Date.now() } } }))
    },
    reset: () => {
      clearTimers()
      set({ connection: 'connecting', live: {}, lastTickAt: null, commands: {} })
    },
  }
})

/** One machine's live fields, or undefined before a tick has named it. */
export function useLiveMachine(assetId: string): TickMachine | undefined {
  return useFloor((state) => state.live[assetId])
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

/** What this client last heard of a machine's command, or null if nothing. */
export function useHeardCommand(assetId: string): Heard | null {
  return useFloor((state) => state.commands[assetId] ?? null)
}
