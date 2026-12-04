// Needs attention (IA §3 item 2): what on the floor wants a person, above
// the map, only when there is any. Plain functions over what the app holds.
import type { Unreachable } from '@/api/schema'
import type { Game } from '@/domain/games'
import { currentCommand, isBeingSwitched, type Heard } from './commands'
import type { LiveGames } from './stream'
import { byTrouble } from './status'
import { gamesNow } from './stream'
import { count } from './words'

/**
 * The games that need someone, by asset tag: abandoned, then drawing nothing,
 * each longest first. By their live status, as the tiles show it. A game
 * being switched is left out: one five seconds into a reboot draws nothing,
 * as it should (api_v2.md §4 `problems`, the same filter).
 */
export function gamesNeedingAttention(
  games: readonly Game[],
  live: LiveGames,
  commands: Readonly<Record<string, Heard>>,
  readAt: number,
): string[] {
  return gamesNow(games, live)
    .filter((game) => game.status === 'abandoned' || game.status === 'no_draw')
    .filter((game) => !isBeingSwitched(currentCommand(game, readAt, commands[game.asset_id] ?? null)))
    // Abandoned first (someone walked away from a game still running), then drawing nothing.
    .sort((a, b) => byTrouble(a.status, b.status) || since(a) - since(b))
    .map((game) => game.asset_id)
}

function since(game: Game): number {
  return game.status_since === null ? Infinity : Date.parse(game.status_since)
}

/**
 * What a row says about something juice can't reach, briefly, for the people
 * who act on it (the map shows which games are dark): a strip by its name, or
 * the collector once, rather than a strip at a time, since the strips are
 * then fine. With how many games it darkens.
 */
export function unreachableText(entry: Unreachable): { title: string; detail: string } {
  const games = count(entry.affects.length, 'game')
  switch (entry.kind) {
    case 'unreachable_device':
      return { title: `Can’t reach ${entry.name}`, detail: games }
    // The collector is juice's own part, not a word the front desk knows: say what it means for them.
    case 'collector_offline':
      return { title: 'Can’t reach any strips', detail: games }
    case 'collector_silent':
      return { title: 'Catching up on readings', detail: 'Floor not updating' }
    default: {
      const unknown: never = entry.kind
      throw new Error(`unknown unreachable kind: ${String(unknown)}`)
    }
  }
}
