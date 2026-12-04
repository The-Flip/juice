// The floor's headline counts (IA §3 item 4), under the map: how many of
// juice's games are on, how many are being played, and how many need someone.
// Plain counting over the live statuses the tiles show, so the two agree.
import type { Game } from '@/domain/games'
import { gamesNeedingAttention } from './attention'
import type { Heard } from './commands'
import type { LiveGames } from './stream'
import { gamesNow } from './stream'

export interface FloorCounts {
  /** Relay on. "On" means the relay; a game juice can't reach has none (api_v2.md §3). */
  on: number
  playing: number
  /** The games in Needs attention: abandoned or drawing nothing, and not being switched. */
  problems: number
  /** Kept apart from the problems, as `/floor`'s counts keep it (api_v2.md §4). */
  unreachable: number
}

export function floorCounts(
  games: readonly Game[],
  live: LiveGames,
  commands: Readonly<Record<string, Heard>>,
  readAt: number,
): FloorCounts {
  const now = gamesNow(games, live)
  return {
    on: now.filter((game) => game.relay === 'on').length,
    playing: now.filter((game) => game.status === 'playing').length,
    problems: gamesNeedingAttention(games, live, commands, readAt).length,
    unreachable: now.filter((game) => game.status === 'unreachable').length,
  }
}
