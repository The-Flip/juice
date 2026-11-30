// The floor as the live stream last described it (app/CLAUDE.md "Data"):
// whether the stream is live, and each machine's live fields. Components read
// it through the hooks below, each selecting only what it shows.
import { create } from 'zustand'
import type { ReadingTick, TickMachine } from '@/api/schema'
import { applyTick, type LiveMachines } from '@/domain/stream'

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
  setConnection: (connection: Connection) => void
  takeTick: (tick: ReadingTick) => void
  clearLive: () => void
  reset: () => void
}

export const useFloor = create<FloorStore>()((set) => ({
  connection: 'connecting',
  live: {},
  lastTickAt: null,
  setConnection: (connection) => set({ connection }),
  takeTick: (tick) => set((state) => ({ live: applyTick(state.live, tick), lastTickAt: Date.now() })),
  clearLive: () => set({ live: {} }),
  reset: () => set({ connection: 'connecting', live: {}, lastTickAt: null }),
}))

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
