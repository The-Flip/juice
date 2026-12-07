// The live stream's rules (api_v2.md §5), as plain functions: when what is on
// screen must be re-read, how a reading tick changes a game, and how long
// to wait before trying again.
import type { ReadingTick, StreamFrame, TickMachine } from '@/api/schema'
import type { Game } from '@/domain/games'

/** Where this client is in the stream: the frame it saw last, if any. */
export interface Link {
  lastSeq: number | null
}

export const NEW_LINK: Link = { lastSeq: null }

/**
 * Takes one frame, and says whether what the screen shows must be re-read:
 * after a gap in `seq` (events were dropped), when the server says it dropped
 * some, and on every hello but the first — a hello means a new connection, and
 * whatever happened while there was none was missed, restarted server or not.
 * (The connection re-reads on the first hello too, for what changed before it
 * was subscribed: see src/floor/connection.ts.)
 */
export function follow(link: Link, frame: StreamFrame): { link: Link; resync: boolean } {
  const next = { lastSeq: frame.seq }
  const gap = link.lastSeq === null || frame.seq !== link.lastSeq + 1
  switch (frame.type) {
    case 'hello':
      return { link: next, resync: link.lastSeq !== null }
    case 'resync_required':
      return { link: next, resync: true }
    case 'reading_tick':
    case 'command':
    case 'operation':
    case 'infrastructure':
    case 'lock':
    case 'floor_map':
    case 'strip':
    case 'assignments':
    case 'relabel':
    case 'calibration':
      return { link: next, resync: gap }
    default: {
      // The type check makes every kind known today handled above. At run time
      // a newer server may send a kind this build doesn't know: step over it,
      // keeping count, rather than drop a connection that is working.
      const unknown: never = frame
      void unknown
      return { link: next, resync: gap }
    }
  }
}

/** Each game's live fields, by asset tag. */
export type LiveGames = Readonly<Record<string, TickMachine>>

/**
 * The live fields after a tick. A game whose fields didn't change keeps its
 * entry, so a screen subscribed to it doesn't redraw once a second for nothing.
 */
export function applyTick(live: LiveGames, tick: ReadingTick): LiveGames {
  const next: Record<string, TickMachine> = { ...live }
  for (const game of tick.machines) {
    const before = live[game.asset_id]
    next[game.asset_id] = before && sameLiveFields(before, game) ? before : game
  }
  return next
}

function sameLiveFields(a: TickMachine, b: TickMachine): boolean {
  return (
    a.status === b.status &&
    a.activity === b.activity &&
    a.activity_unknown_because === b.activity_unknown_because &&
    a.status_since === b.status_since &&
    a.relay === b.relay &&
    a.draw_watts === b.draw_watts
  )
}

/**
 * A game as read, with the latest tick's live fields laid over it. Only the
 * live fields: a tick's operator-only keys never reach a visitor's game.
 */
export function withLive(game: Game, live: TickMachine | undefined): Game {
  if (!live) return game
  return {
    ...game,
    status: live.status,
    activity: live.activity,
    activity_unknown_because: live.activity_unknown_because,
    status_since: live.status_since,
    relay: live.relay,
    draw_watts: live.draw_watts,
  }
}

/** Every game as it is now: each as read, with the stream's live fields laid over it. */
export function gamesNow(games: readonly Game[], live: LiveGames): Game[] {
  return games.map((game) => withLive(game, live[game.asset_id]))
}

/** How long to wait before reconnecting, after `attempt` failures in a row. */
export function reconnectDelay(attempt: number): number {
  return Math.min(1000 * 2 ** (attempt - 1), 30_000)
}

// At most one re-read in this long: a client re-reading every second is what
// overflowed the server's queue in the first place (api_v2.md §5).
const RESYNC_GAP_MS = 5_000

/** How long to wait before re-reading, given when the last re-read was. */
export function resyncDelay(now: number, lastResyncAt: number | null): number {
  if (lastResyncAt === null) return 0
  return Math.max(0, lastResyncAt + RESYNC_GAP_MS - now)
}
