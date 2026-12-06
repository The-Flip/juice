// A game, in words: how the Games spoke orders them, and what a
// game's page says about one.
import { ApiError } from '@/api/client'
import type { Machine } from '@/api/schema'
import { durationText } from '@/domain/duration'
import { byTrouble, type Status } from '@/domain/status'
import { stripPath } from '@/domain/strips'
import { count } from '@/domain/words'

/**
 * A game juice monitors: one with an outlet. The API calls it a machine
 * (`/api/v2/machines`); a game on the floor without one is "not monitored".
 */
export type Game = Machine

// FlipFix's rule (`strip_leading_articles`). FlipFix applies it to the
// model's name, and juice only has the game's own name, so the two lists can
// differ where those differ ("Pokemon (Premium)").
const LEADING_ARTICLE = /^(The|A|An)\s+/i

/** A game's page: by asset tag, never by outlet, so a link survives the game moving (IA §1). */
export function gamePath(assetId: string): string {
  return `/m/${encodeURIComponent(assetId)}`
}

/** The name a game is filed under: "The Addams Family" under A. */
export function sortName(name: string): string {
  return name.replace(LEADING_ARTICLE, '') || name
}

const byWords = new Intl.Collator('en', { sensitivity: 'base' })

const byName = (a: Game, b: Game) =>
  byWords.compare(sortName(a.name), sortName(b.name)) || byWords.compare(a.asset_id, b.asset_id)

/** A–Z by sort name; games with the same name by asset tag, so the order is stable. */
export function gamesByName(games: readonly Game[]): Game[] {
  return [...games].sort(byName)
}

/** How the Games list is sorted: A–Z, by status, or by the year the game was made. */
export type GameSort = 'name' | 'status' | 'year'

export const GAME_SORTS: readonly GameSort[] = ['name', 'status', 'year']

/** The sort an address asks for (`?sort=`): A–Z unless it names another. */
export function gameSortFrom(param: string | null): GameSort {
  return param === 'status' || param === 'year' ? param : 'name'
}

export function sortLabel(sort: GameSort): string {
  switch (sort) {
    case 'name':
      return 'A–Z'
    case 'status':
      return 'Status'
    case 'year':
      return 'Year'
    default: {
      const unknown: never = sort
      throw new Error(`unknown sort: ${String(unknown)}`)
    }
  }
}

/**
 * The list in the order asked for, A–Z within a status or a year. `statusOf`
 * gives a game's status as it is now (the stream's), not as the list was read.
 */
export function gamesSorted(games: readonly Game[], sort: GameSort, statusOf: (game: Game) => Status): Game[] {
  switch (sort) {
    case 'name':
      return gamesByName(games)
    case 'status':
      return [...games].sort((a, b) => byTrouble(statusOf(a), statusOf(b)) || byName(a, b))
    case 'year':
      // No year: last.
      return [...games].sort((a, b) => (a.year ?? Infinity) - (b.year ?? Infinity) || byName(a, b))
    default: {
      const unknown: never = sort
      throw new Error(`unknown sort: ${String(unknown)}`)
    }
  }
}

/** Which way a lock holds the game, or null when it is not locked. */
export function lockLabel(lockMode: Game['lock_mode']): string | null {
  switch (lockMode) {
    case 'on':
      return 'Locked on'
    case 'off':
      return 'Locked off'
    case null:
      return null
    default: {
      const unknown: never = lockMode
      throw new Error(`unknown lock mode: ${String(unknown)}`)
    }
  }
}

export function gameCount(n: number): string {
  return n === 0 ? 'No games' : count(n, 'game')
}

/**
 * How long the game has been as it is. For a drawing status the server's
 * time is when it started drawing, not when this status began (api_v2.md §3),
 * so those say exactly that; a game juice can't measure says "on", which
 * is the relay.
 */
export function statusSinceText(game: Game, now: number): string | null {
  if (game.status_since === null) return null
  const lasted = durationText(now - Date.parse(game.status_since))
  switch (game.status) {
    case 'unreachable':
      return `Not heard from for ${lasted}`
    case 'off':
      return `Off for ${lasted}`
    case 'no_draw':
      return `No draw for ${lasted}`
    case 'powered':
      // Without a meter (or a reading yet) juice saw the relay close, not a draw.
      return game.activity_unknown_because === 'unmetered' || game.activity_unknown_because === 'no_measurement'
        ? `On for ${lasted}`
        : `Drawing power for ${lasted}`
    case 'attract':
    case 'playing':
    case 'abandoned':
      return `Drawing power for ${lasted}`
    default: {
      const unknown: never = game.status
      throw new Error(`unknown status: ${String(unknown)}`)
    }
  }
}

/**
 * Why juice can't say what a powered game is doing, so "Powered" never reads
 * as a confident blank (status_vocabulary.md §2). Null for every other status:
 * Off, No draw and Unreachable already say why there is no activity.
 */
export function activityNote(game: Game): string | null {
  if (game.status !== 'powered') return null
  const reason = game.activity_unknown_because
  switch (reason) {
    case 'uncalibrated':
      return 'Uncalibrated: play time not measurable'
    case 'unmetered':
      return 'No meter: play time not measurable'
    case 'no_measurement':
      return 'No reading yet'
    // Not reasons a powered game has; the status already covers them.
    case 'not_drawing':
    case 'unreachable':
    case null:
      return null
    default: {
      const unknown: never = reason
      throw new Error(`unknown reason: ${String(unknown)}`)
    }
  }
}

/** The draw now. No measurement is not zero, so it says so. */
export function drawText(watts: number | null): string {
  return watts === null ? 'Not measured' : `${Math.round(watts)} W`
}

/** The asset tag, and the year when FlipFix has one. */
export function identityText(game: Game): string {
  return game.year === null ? game.asset_id : `${game.asset_id} · ${game.year}`
}

/** Where it is plugged in, and its strip's page. Only signed-in people are sent this; null for a visitor. */
export function whereItIsPluggedIn(game: Game): { text: string; path: string } | null {
  if (game.strip === undefined || game.device_id === undefined) return null
  const text = game.outlet == null ? `Strip ${game.strip}` : `Strip ${game.strip} · outlet ${game.outlet}`
  return { text, path: stripPath(game.device_id) }
}

/**
 * Why a game's page has no game to show: no game has that asset tag,
 * two outlets are labelled with it (a Kasa label typo, fixed at the strip),
 * or juice could not be read at all.
 */
type GameLoadProblem = 'no_such_game' | 'two_outlets' | 'failed'

export function gameLoadProblem(error: unknown): GameLoadProblem {
  if (error instanceof ApiError && error.code === 'unknown_machine') return 'no_such_game'
  if (error instanceof ApiError && error.code === 'ambiguous_assignment') return 'two_outlets'
  return 'failed'
}

/**
 * Two outlets carry this asset tag. Someone signed in can fix the label; a
 * visitor is only told what is wrong.
 */
export function twoOutletsText(assetId: string, signedIn: boolean): string {
  return signedIn
    ? `Two outlets are labelled ${assetId}. Fix the Kasa label so only one is.`
    : 'juice can’t tell which outlet this game is on right now.'
}
