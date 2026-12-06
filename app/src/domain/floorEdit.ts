// Editing the floor map (docs/app-v2/floor_map.md, "Editing the map"), as
// plain functions: where each game stands in a draft, what a drop does to it,
// what changed since the layout saved, and the geometry a drag needs.
import type { FloorMap, PlaceEdit, UnplacedGame } from '@/api/schema'

/** A place in the room: column from the left, row from the top, both from 1. */
export interface Spot {
  column: number
  row: number
}

export interface Room {
  columns: number
  rows: number
}

/** Where each game on the map stands, by asset id. */
export type Placed = Readonly<Record<string, Spot>>

const COLUMN_LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'

/** "B13": the column's letter and the row. Only the editor shows a spot's name. */
export function spotName(spot: Spot): string {
  return `${COLUMN_LETTERS.charAt(spot.column - 1)}${spot.row}`
}

export function placedFrom(map: FloorMap): Placed {
  return Object.fromEntries(map.places.map((place) => [place.asset_id, { column: place.column, row: place.row }]))
}

/** The places as a save sends them (`PUT /api/v2/floor-map`), in reading order. */
export function placesToSave(placed: Placed): PlaceEdit[] {
  return Object.entries(placed)
    .map(([asset_id, spot]) => ({ asset_id, column: spot.column, row: spot.row }))
    .sort(inReadingOrder)
}

/** The game standing at a spot, if any. */
export function gameAt(placed: Placed, spot: Spot): string | null {
  for (const [assetId, at] of Object.entries(placed)) if (sameSpot(at, spot)) return assetId
  return null
}

/**
 * What letting a dragged game go at `to` does. Games in the way are pushed one
 * step each in the direction of the drag, up to the first empty spot, the
 * dragged game's own spot counting as empty. A drag that is diagonal pushes
 * along its main direction, and down or up the rows when it is exactly
 * diagonal. A line that reaches the wall before an empty spot refuses the
 * drop, naming the game against it; no other direction is tried.
 */
export type Drop =
  | { kind: 'move'; placed: Placed; pushed: string[] }
  | { kind: 'refused'; against: string }
  | { kind: 'nothing' }

export function drop(room: Room, placed: Placed, assetId: string, to: Spot): Drop {
  const from = placed[assetId]
  if (!from || sameSpot(from, to)) return { kind: 'nothing' }
  const step = pushDirection(from, to)
  const inTheWay: string[] = []
  let at = to
  for (;;) {
    const there = gameAt(placed, at)
    if (there === null || there === assetId) break
    inTheWay.push(there)
    at = { column: at.column + step.column, row: at.row + step.row }
    if (!inRoom(room, at)) return { kind: 'refused', against: there }
  }
  const next: Record<string, Spot> = { ...placed, [assetId]: to }
  for (const pushed of inTheWay) {
    const was = placed[pushed]!
    next[pushed] = { column: was.column + step.column, row: was.row + step.row }
  }
  return { kind: 'move', placed: next, pushed: inTheWay }
}

/** A game put at an empty spot from the list of every game: placed, or moved there if it was on the map. */
export function putAt(placed: Placed, assetId: string, spot: Spot): Placed {
  return { ...placed, [assetId]: spot }
}

/** A game put where another stands, which comes off the map: placed, or moved there if it was on it. */
export function replace(placed: Placed, out: string, into: string): Placed {
  const spot = placed[out]
  if (!spot || out === into) return placed
  return putAt(takeOff(placed, out), into, spot)
}

export function takeOff(placed: Placed, assetId: string): Placed {
  const next = { ...placed }
  delete next[assetId]
  return next
}

/** One game's change between the layout saved and the draft. */
export type Change =
  | { asset_id: string; kind: 'moved'; from: Spot; to: Spot }
  | { asset_id: string; kind: 'placed'; to: Spot }
  | { asset_id: string; kind: 'taken_off'; from: Spot }

/** Every game the draft changes, in the room's reading order of where each ends up (or left). */
export function changes(saved: Placed, draft: Placed): Change[] {
  const out: Change[] = []
  for (const assetId of new Set([...Object.keys(saved), ...Object.keys(draft)])) {
    const from = saved[assetId]
    const to = draft[assetId]
    if (from && to && !sameSpot(from, to)) out.push({ asset_id: assetId, kind: 'moved', from, to })
    else if (!from && to) out.push({ asset_id: assetId, kind: 'placed', to })
    else if (from && !to) out.push({ asset_id: assetId, kind: 'taken_off', from })
  }
  const where = (change: Change) => (change.kind === 'taken_off' ? change.from : change.to)
  return out.sort((a, b) => inReadingOrder(where(a), where(b)))
}

/**
 * A draft kept in this tab (sessionStorage), if it is one, and this person's.
 * Anything else is nothing: a draft kept by an older build of the app, or
 * by someone else signed in on the same tab before.
 */
export function keptDraft(kept: unknown, actor: string | null): { base: FloorMap; placed: Placed } | null {
  if (!isRecord(kept) || kept.actor !== actor || !isFloorMap(kept.base) || !isRecord(kept.placed)) return null
  const placed: Record<string, Spot> = {}
  for (const [assetId, spot] of Object.entries(kept.placed)) {
    if (!isSpot(spot)) return null
    placed[assetId] = { column: spot.column, row: spot.row }
  }
  return { base: kept.base, placed }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function isSpot(value: unknown): value is Spot {
  return isRecord(value) && Number.isInteger(value.column) && Number.isInteger(value.row)
}

function isFloorMap(value: unknown): value is FloorMap {
  return (
    isRecord(value) &&
    typeof value.version === 'string' &&
    Number.isInteger(value.columns) &&
    Number.isInteger(value.rows) &&
    Array.isArray(value.places) &&
    value.places.every((place) => isSpot(place) && isRecord(place) && typeof place.asset_id === 'string') &&
    Array.isArray(value.unplaced) &&
    value.unplaced.every((game) => isRecord(game) && typeof game.asset_id === 'string')
  )
}

/** Where a change takes a game, in the review before saving: "B2 → B3". */
export function changeWhere(change: Change): string {
  switch (change.kind) {
    case 'moved':
      return `${spotName(change.from)} → ${spotName(change.to)}`
    case 'placed':
      return `off the map → ${spotName(change.to)}`
    case 'taken_off':
      return `${spotName(change.from)} → off the map`
    default: {
      const unknown: never = change
      throw new Error(`unknown change: ${JSON.stringify(unknown)}`)
    }
  }
}

/** A game the editor can put on the map, named as FlipFix names it; null for one nobody has named. */
export type EditorGame = Omit<UnplacedGame, 'name'> & { name: string | null }

/**
 * Every game the editor offers: FlipFix's, on the map or not, sorted by name,
 * the asset tag standing in for a game with none.
 */
export function everyGame(map: FloorMap): EditorGame[] {
  const games: EditorGame[] = [
    ...map.places.map(({ asset_id, name, short_name }) => ({ asset_id, name, short_name })),
    ...map.unplaced,
  ]
  return games.sort((a, b) => (a.name ?? a.asset_id).localeCompare(b.name ?? b.asset_id))
}

/** A drag under way: the game lifted, and the spot under the pointer, if any. */
export interface Dragging {
  assetId: string
  over: Spot | null
}

/** What one spot shows in the editor. */
export interface SpotState {
  /** The game standing there, as the editor draws it. */
  assetId: string | null
  /** Its spot differs from the one saved, counting a drag's preview. */
  changed: boolean
  /** The lifted game's own spot: it stays there, as it is in the draft, until let go. */
  lifted: boolean
  /** A game the drag would push here. */
  pushed: boolean
  /** Where the drag is aimed: there it would land, or there it is refused. */
  target: 'drop' | 'refused' | null
}

/**
 * What a spot shows: the draft, with a drag's preview laid over it. The game
 * lifted stays drawn in its own spot until it is let go (its touches go to
 * that element, which must not leave the page), and also where it would land.
 */
export function spotState(
  { saved, placed, dragging, preview }: { saved: Placed; placed: Placed; dragging: Dragging | null; preview: Drop | null },
  spot: Spot,
): SpotState {
  const shown = preview?.kind === 'move' ? preview.placed : placed
  const lifted = dragging !== null && sameSpot(placed[dragging.assetId], spot)
  const assetId = lifted ? dragging.assetId : gameAt(shown, spot)
  const now = assetId === null ? undefined : lifted ? placed[assetId] : shown[assetId]
  return {
    assetId,
    changed: assetId !== null && !sameSpot(saved[assetId], now),
    lifted,
    pushed: preview?.kind === 'move' && assetId !== null && !lifted && preview.pushed.includes(assetId),
    target: dragging?.over && sameSpot(dragging.over, spot) ? (preview?.kind === 'refused' ? 'refused' : 'drop') : null,
  }
}

/** What the bar says when a game is moved or put on the map: "Ballyhoo B2 → B3, pushing Roto Pool." */
export function movedSaid(name: (assetId: string) => string, assetId: string, from: Spot | undefined, to: Spot, pushed: readonly string[]): string {
  const moved = from ? `${name(assetId)} ${spotName(from)} → ${spotName(to)}` : `${name(assetId)} put at ${spotName(to)}`
  return pushed.length ? `${moved}, pushing ${inWords(pushed.map(name))}.` : `${moved}.`
}

/** What the bar says when one game replaces another. */
export function replacedSaid(name: (assetId: string) => string, out: string, into: string, spot: Spot): string {
  return `${name(into)} replaces ${name(out)} at ${spotName(spot)}.`
}

/** What the bar says when a drop is refused: the game the push couldn't move. */
export function refusedSaid(name: (assetId: string) => string, against: string): string {
  return `Can’t move ${name(against)}: it is against the wall.`
}

function inWords(names: readonly string[]): string {
  return names.length < 2 ? names.join('') : `${names.slice(0, -1).join(', ')} and ${names.at(-1)}`
}

/** Where the map's grid of spots is on the screen, in px, as getBoundingClientRect gives it. */
export interface Box {
  left: number
  top: number
  width: number
  height: number
}

/**
 * The spot under the pointer, from where the map is drawn on the screen now:
 * not from the element under the finger, so it stays right while the page
 * scrolls under a finger held still. The gap after a spot counts as part of
 * it, so the pointer is never between two. Null off the map.
 */
export function spotUnderPointer(grid: Box, room: Room, gap: number, x: number, y: number): Spot | null {
  if (x < grid.left || x >= grid.left + grid.width || y < grid.top || y >= grid.top + grid.height) return null
  const across = (grid.width - gap * (room.columns - 1)) / room.columns + gap
  const down = (grid.height - gap * (room.rows - 1)) / room.rows + gap
  return {
    column: Math.min(room.columns, Math.floor((x - grid.left) / across) + 1),
    row: Math.min(room.rows, Math.floor((y - grid.top) / down) + 1),
  }
}

// How near an edge of the view a dragging pointer starts the page scrolling,
// and the fastest it goes, in px per frame (about 1,400 px a second).
const SCROLL_EDGE = 72
const SCROLL_FASTEST = 24

/**
 * How far to scroll the page this frame while dragging, in px: up (negative)
 * near the top of the part of the screen the map scrolls in, down near the
 * bottom, faster the nearer, at full speed past the edge (over the header or
 * the bars), and not at all in between.
 */
export function scrollStep(view: { top: number; bottom: number }, y: number): number {
  const intoTop = (view.top + SCROLL_EDGE - y) / SCROLL_EDGE
  if (intoTop > 0) return -Math.ceil(SCROLL_FASTEST * Math.min(1, intoTop))
  const intoBottom = (y - (view.bottom - SCROLL_EDGE)) / SCROLL_EDGE
  if (intoBottom > 0) return Math.ceil(SCROLL_FASTEST * Math.min(1, intoBottom))
  return 0
}

function pushDirection(from: Spot, to: Spot): Spot {
  const across = to.column - from.column
  const down = to.row - from.row
  return Math.abs(across) > Math.abs(down) ? { column: Math.sign(across), row: 0 } : { column: 0, row: Math.sign(down) }
}

function inRoom(room: Room, spot: Spot): boolean {
  return spot.column >= 1 && spot.column <= room.columns && spot.row >= 1 && spot.row <= room.rows
}

/** The same column and row. No spot (a game not on the map) is the same as none. */
export function sameSpot(a: Spot | undefined, b: Spot | undefined): boolean {
  return a !== undefined && b !== undefined && a.column === b.column && a.row === b.row
}

function inReadingOrder(a: Spot, b: Spot): number {
  return a.row - b.row || a.column - b.column
}
