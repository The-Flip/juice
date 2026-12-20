// Strips and the outlets on them (docs/app-v2/outlet_assignment.md, "Strips"),
// as plain functions. A strip is placed by where its games stand on the floor
// map, so the list follows the room and needs no order of its own.
import type { Outlet, Place, Strip } from '@/api/schema'
import { requestProblem } from '@/api/client'
import { durationText } from './duration'
import { drawText } from './games'
import { statusLabel, type Status } from './status'

export type { Outlet, Strip }

/** Where a strip is: a spot on the floor map. */
export interface StripPlace {
  row: number
  column: number
}

/** A strip's address in the app: under Outlets, the spoke its outlets are found in. */
export function stripPath(deviceId: string): string {
  return `/outlets/${encodeURIComponent(deviceId)}`
}

/** A plug with one outlet. The API calls it a strip as well; the screens don't. */
export function isPlug(strip: Strip): boolean {
  return strip.outlets.length === 1 && strip.outlets[0]!.outlet === null
}

/** What a strip is called: a plug by the game on it, which is what staff know it by. */
export function stripName(strip: Strip): string {
  const game = isPlug(strip) ? strip.outlets[0]!.machine : null
  return game?.name ?? strip.name
}

/** Its games' places on the map, in outlet order: the line drawn through them. */
function placesOf(strip: Strip, places: readonly Place[]): Place[] {
  const byAssetId = new Map(places.map((place) => [place.asset_id, place]))
  return strip.outlets.flatMap((outlet) => {
    const found = outlet.machine && byAssetId.get(outlet.machine.asset_id)
    return found ? [found] : []
  })
}

/** Where a game is plugged in, after its name on the strips map: the strip and its outlet, or a plug of its own. */
export function whereOnStrip(strip: Strip, outlet: number | null): string {
  return outlet === null ? 'a plug of its own' : `${stripName(strip)}, outlet ${outlet}`
}

/** Where a strip is: its first game from the top of the map, then from the left; null when none of its games is on it. */
export function stripPlace(strip: Strip, places: readonly Place[]): StripPlace | null {
  let first: StripPlace | null = null
  for (const { row, column } of placesOf(strip, places)) {
    if (!first || row < first.row || (row === first.row && column < first.column)) first = { row, column }
  }
  return first
}

/** The strips as the room has them, from the top of the map down; those with no game on it last, by name. */
export function stripsInFloorOrder(strips: readonly Strip[], places: readonly Place[]): Strip[] {
  const placed = new Map(strips.map((strip) => [strip.device_id, stripPlace(strip, places)]))
  return [...strips].sort((a, b) => {
    const pa = placed.get(a.device_id) ?? null
    const pb = placed.get(b.device_id) ?? null
    if (pa && pb && (pa.row !== pb.row || pa.column !== pb.column)) return pa.row - pb.row || pa.column - pb.column
    if (pa && !pb) return -1
    if (!pa && pb) return 1
    return stripName(a).localeCompare(stripName(b))
  })
}

/** The asset ids of a strip's games on the map, in outlet order. */
export function stripLine(strip: Strip, places: readonly Place[]): string[] {
  return placesOf(strip, places).map((place) => place.asset_id)
}

/**
 * What a strip draws: the server's total of what it measured, and how many
 * outlets that total leaves out (api_v2.md §7), so a part never reads as the whole.
 */
function drawn(strip: Strip): string {
  if (strip.draw_watts === null) return 'not measured'
  const left = strip.unmeasured_outlets
  const total = `${Math.round(strip.draw_watts)} W`
  return left === 0 ? total : `${total}, ${left} ${left === 1 ? 'outlet' : 'outlets'} not measured`
}

/** The strips list's line about one: how many games, how many open, what it draws; or how long juice hasn't reached it. */
export function stripSummary(strip: Strip, now: number): string {
  if (strip.status === 'unreachable') return stripStatusText(strip, now)
  if (isPlug(strip)) {
    const only = strip.outlets[0]!
    return `${only.machine ? statusLabel(only.status) : 'No game'} · ${drawn(strip)}`
  }
  const games = strip.outlets.filter((outlet) => outlet.machine).length
  const open = strip.outlets.length - games
  return `${games} ${games === 1 ? 'game' : 'games'} · ${open ? `${open} open` : 'full'} · ${drawn(strip)}`
}

/** The line above the strips list: how many strips and plugs, and how many outlets have no game. */
export function stripCounts(strips: readonly Strip[], plugs: readonly Strip[]): string {
  const open = [...strips, ...plugs].reduce((sum, strip) => sum + strip.outlets.filter((outlet) => !outlet.machine).length, 0)
  const stripsText = `${strips.length} ${strips.length === 1 ? 'strip' : 'strips'}`
  const plugsText = plugs.length === 0 ? '' : ` and ${plugs.length} ${plugs.length === 1 ? 'plug of its own' : 'plugs of their own'}`
  return `${stripsText}${plugsText}. ${open} ${open === 1 ? 'outlet has' : 'outlets have'} no game.`
}

/** Whether juice can reach a strip, and for how long it hasn't. */
export function stripStatusText(strip: Strip, now: number): string {
  if (strip.status === 'reachable') return 'Reachable'
  return strip.since === null ? 'Can’t reach it' : `Can’t reach it for ${durationText(now - Date.parse(strip.since))}`
}

/** What a strip draws now; a dash for one juice can't reach. */
export function stripDrawText(strip: Strip): string {
  if (strip.status === 'unreachable') return '—'
  return strip.draw_watts === null ? drawText(null) : drawn(strip)
}

/** An outlet by its place on the strip, or the one outlet a plug has. */
export function outletTitle(outlet: Outlet): string {
  return outlet.outlet === null ? 'The plug' : `Outlet ${outlet.outlet}`
}

// The labels spare outlets carry in the museum ("Unused", "Unused 9b - 2",
// "Coin op unused (Plug 5)", "Plug 3", "Outlet 5-5"):
// "Plug" and "Outlet" only as the whole label, so "Outlet lamp" is a name.
const SPARE = /^\s*$|unused|^\s*(plug|outlet)[\s\d-]*$/i

/** The label juice writes on a spare outlet, and an empty name asks for. */
export const UNUSED = 'Unused'

/** Whether a label is a spare outlet's, saying nothing of what is on it. */
export function isSpareLabel(label: string): boolean {
  return SPARE.test(label)
}

/**
 * An outlet's Kasa label when it says what is on it ("West Neon"), or null
 * when it is a spare's. Only worth showing on an outlet with no game.
 */
export function labelNote(outlet: Outlet): string | null {
  return isSpareLabel(outlet.alias) ? null : outlet.alias.trim()
}

/** What an outlet with no game has on it: its label when that says, else nothing. */
export function openOutletText(outlet: Outlet): string {
  const note = labelNote(outlet)
  return note === null ? 'No game' : `“${note}”`
}

/** What an outlet draws now; nothing for one juice can't reach, whose last reading is not a current one. */
export function outletDrawText(status: Status, watts: number | null): string {
  return status === 'unreachable' ? '' : drawText(watts)
}

/**
 * An outlet's colour on its strip's graph and beside it in the list: by its
 * number, never its place in a list, so a colour always means the same
 * outlet. A strip has at most six.
 */
export function outletColour(outlet: number | null): string {
  return `var(--series-${(((outlet ?? 1) - 1) % 6) + 1})`
}

/** What an outlet drew as the strip's graph shows it, beside it in the list: at a moment ("then"), or the view's average. */
export function outletThenText(watts: number | null, shown: 'moment' | 'average'): { watts: string; note: string } {
  return { watts: watts === null ? '–' : `${Math.round(watts)} W`, note: shown === 'moment' ? 'then' : 'average' }
}

/** Why a rename came to nothing, and what to do. */
export function whyNotRenamed(error: unknown): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return 'Not renamed: your session ended. Sign in again, then rename it.'
    case 'not_allowed':
      return 'Not renamed: your account can’t rename strips.'
    case 'answered':
      return `Not renamed: juice answered “${problem.error.message}”.`
    case 'unreachable':
      return 'Not renamed: can’t reach juice. Check the connection, then try again.'
    case 'no_answer':
      return 'juice didn’t answer in time. Look at the name, and rename it again if it hasn’t changed.'
    case 'unknown':
      return 'Not renamed: something went wrong. Try again, and report it if it keeps happening.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}
