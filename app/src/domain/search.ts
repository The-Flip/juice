// Finding a game on Games (IA §1, §4): by name or asset tag, as the
// front desk types it, quickly and roughly.
import type { Game } from '@/domain/games'
import { gameCount, type GameSort } from './games'
import { count } from './words'

/** Lower case, no accents, no punctuation: "Ms. Pac-Man" → "ms pacman". */
function plain(text: string): string {
  return text
    .normalize('NFD')
    .replace(/\p{M}/gu, '')
    .replace(/[^\p{L}\p{N}\s]/gu, '')
    .toLowerCase()
}

/** A game as a search sees it: a name and a tag. */
type Findable = Pick<Game, 'name' | 'asset_id'>

/** Whether `word` is in the game's name or tag, or is its tag without the zeros ("m21" for M0021, and only M0021). */
function findsIt(game: Findable, word: string): boolean {
  const tag = game.asset_id.toLowerCase()
  return plain(game.name).includes(word) || tag.includes(word) || tag.replace(/^([a-z]+)0+(?=\d)/, '$1') === word
}

/** The games with every word of `query` somewhere in their name or tag, in the order given. */
export function gamesMatching<G extends Findable>(games: readonly G[], query: string): readonly G[] {
  const words = plain(query).split(/\s+/).filter(Boolean)
  if (words.length === 0) return games
  return games.filter((game) => words.every((word) => findsIt(game, word)))
}

/** Whether `query` asks for anything: a blank one shows every game. */
function isSearching(query: string): boolean {
  return query.trim() !== ''
}

/** The game a search found, when it found exactly one: Enter opens it. */
export function theOnlyMatch(query: string, matching: readonly Game[]): Game | null {
  return isSearching(query) && matching.length === 1 ? (matching[0] ?? null) : null
}

/** Whether a search found nothing (a blank one finds every game). */
export function nothingMatches(query: string, matching: readonly Game[]): boolean {
  return isSearching(query) && matching.length === 0
}

/** The line under the search field: "31 games", "2 of 31 games", or that nothing matched. */
export function searchSummary(query: string, shown: number, total: number): string {
  if (!isSearching(query)) return gameCount(total)
  if (shown === 0) return `No game matches “${query.trim()}”.`
  return `${shown} of ${count(total, 'game')}`
}

/** The Games list showing `query`, sorted by `sort`: where a game's page goes back up to. */
export function gamesListPath(query: string, sort: GameSort = 'name'): string {
  const params = new URLSearchParams()
  if (isSearching(query)) params.set('q', query)
  if (sort !== 'name') params.set('sort', sort)
  return params.size ? `/games?${params}` : '/games'
}

/**
 * Where a game's page goes back up to: the list as it was left, when the
 * list sent you there (its address in the navigation's state), or else the
 * whole list. Only ever the Games list: the state is the browser's to keep.
 */
export function backToGames(state: unknown): string {
  if (typeof state === 'object' && state !== null && 'backTo' in state) {
    const backTo = state.backTo
    if (typeof backTo === 'string' && /^\/games(\?|$)/.test(backTo)) return backTo
  }
  return '/games'
}
