// The floor map (docs/app-v2/floor_map.md): the room as a grid, every game in
// the place it stands, as plain functions.
import type { FloorMap, Place } from '@/api/schema'
import type { Game } from '@/domain/games'
import { lockLabel } from './games'
import { statusLabel, type Status } from './status'

/**
 * One game on the map. A game juice monitors (one with an outlet) has a
 * status; one it doesn't is "not monitored", which is not a status: it
 * simply has none.
 */
export type Tile = { kind: 'monitored'; place: Place; game: Game } | { kind: 'not_monitored'; place: Place }

/**
 * Every place on the map, joined by asset tag to the games juice monitors.
 * Whether juice monitors a game is read from those, not the map: it changes
 * whenever an outlet is relabelled, and the games are re-read when it does.
 */
export function floorTiles(map: FloorMap, games: readonly Game[]): Tile[] {
  const byAssetId = new Map(games.map((game) => [game.asset_id, game]))
  return map.places.map((place) => {
    const game = byAssetId.get(place.asset_id)
    return game ? { kind: 'monitored', place, game } : { kind: 'not_monitored', place }
  })
}

/**
 * What each tile says, by asset tag: FlipFix's short name, else its name,
 * without a leading "The" or anything in brackets ("Addams Family" for "The
 * Addams Family (Coin Op)"), so more of it fits; else the asset tag for a
 * game nobody has named. Games that would then read the same ("Godzilla" for
 * a Pro and a Premium) keep their names whole, so each tile still says which
 * game it is.
 */
export function tileNames(places: readonly Place[]): Map<string, string> {
  const whole = (place: Place) => place.short_name || place.name || place.asset_id
  const names = new Map(places.map((place) => [place.asset_id, trimmed(whole(place)) || whole(place)]))
  // A game given back its whole name can then read like another's shorter
  // one, so look again until no shorter name is shared.
  for (;;) {
    const readers = new Map<string, number>()
    for (const name of names.values()) readers.set(name, (readers.get(name) ?? 0) + 1)
    const shared = places.filter((place) => {
      const name = names.get(place.asset_id) ?? whole(place)
      return (readers.get(name) ?? 0) > 1 && name !== whole(place)
    })
    if (shared.length === 0) return names
    for (const place of shared) names.set(place.asset_id, whole(place))
  }
}

/** A name without a leading "The" or anything in brackets. */
function trimmed(name: string): string {
  return name
    .replace(/^The\s+/, '')
    .replace(/\s*\([^)]*\)/g, '')
    .trim()
}

/**
 * A name shortened in the middle until it `fits`, so its beginning and end
 * both show: "Indiana Jon…Adventure". As much as fits is kept, the beginning
 * getting the odd character, and spaces beside the ellipsis are dropped.
 */
export function shortenInMiddle(text: string, fits: (text: string) => boolean): string {
  if (fits(text)) return text
  const kept = (count: number) => {
    const head = text.slice(0, Math.ceil(count / 2)).trimEnd()
    const tail = text.slice(text.length - Math.floor(count / 2)).trimStart()
    return `${head}…${tail}`
  }
  // The most characters that still fit, by halving: fitting only gets harder as more are kept.
  let low = 0
  let high = text.length - 1
  while (low < high) {
    const middle = Math.ceil((low + high) / 2)
    if (fits(kept(middle))) low = middle
    else high = middle - 1
  }
  return kept(low)
}

/**
 * Whether a name, wrapped at its spaces as a tile wraps it, takes no more than
 * `lines` lines, each of which `fitsOnALine`. A word too long for a line on its
 * own never fits: the tile doesn't break words.
 */
export function wrapsWithin(text: string, lines: number, fitsOnALine: (text: string) => boolean): boolean {
  let full = 0
  let line = ''
  for (const word of text.split(' ')) {
    const longer = line ? `${line} ${word}` : word
    if (fitsOnALine(longer)) {
      line = longer
      continue
    }
    if (!line || !fitsOnALine(word)) return false
    full += 1
    line = word
  }
  return full + 1 <= lines
}

/** One size a tile's text can be: how many lines it leaves room for, and whether a line of text fits across. */
export interface TextSize {
  lines: number
  fitsOnALine: (text: string) => boolean
}

/**
 * How a name sits on its tile, given the sizes its text may be, largest
 * first: whole, at the largest size that holds it; else shortened in the
 * middle at the smallest, which keeps the most of it. A whole name in smaller text reads better than a
 * bigger one cut short, down to the smallest size there is.
 */
export function fitName<Size extends TextSize>(name: string, sizes: readonly [Size, ...Size[]]): { size: Size; shown: string } {
  const whole = sizes.find((size) => wrapsWithin(name, size.lines, size.fitsOnALine))
  if (whole) return { size: whole, shown: name }
  const smallest = sizes[sizes.length - 1] ?? sizes[0]
  return { size: smallest, shown: shortenInMiddle(name, (text) => wrapsWithin(text, smallest.lines, smallest.fitsOnALine)) }
}

/**
 * The sizes a tile's text may be, in px, largest first: the map's own, then
 * half a pixel smaller at a time, and `smallest` last.
 */
export function textSizes(own: number, smallest: number): [number, ...number[]] {
  const sizes: [number, ...number[]] = [own]
  let last = own
  for (; last - 0.5 >= smallest; last -= 0.5) sizes.push(last - 0.5)
  // Ending on the smallest, when the steps from the map's own size miss it.
  if (last > smallest) sizes.push(smallest)
  return sizes
}

/** A row with a game in it, or one without, which the map draws at half height to fit the room on a phone. */
export type RowSize = 'game' | 'empty'

/** Each row of the room, top to bottom. */
export function rowSizes(map: FloorMap): RowSize[] {
  const withGames = new Set(map.places.map((place) => place.row))
  return Array.from({ length: map.rows }, (_, i) => (withGames.has(i + 1) ? 'game' : 'empty'))
}

/** The game whose sheet is open: the one the address names, if it is on the map. */
export function openTile(tiles: readonly Tile[], assetId: string | null): Tile | null {
  return tiles.find((tile) => tile.place.asset_id === assetId) ?? null
}

/** What a screen reader hears after a juice game's name on its tile: its status, and its lock, which the tile shows as an icon. */
export function tileStatusText(game: Game): string {
  const lock = lockLabel(game.lock_mode)
  return `, ${statusLabel(game.status)}${lock ? `, ${lock.toLowerCase()}` : ''}`
}

/** A game's name in full, as its sheet heads it: never the short one a tile makes do with. */
export function gameName(tile: Tile): string {
  switch (tile.kind) {
    case 'monitored':
      return tile.game.name
    case 'not_monitored':
      return tile.place.name ?? tile.place.asset_id
    default: {
      const unknown: never = tile
      throw new Error(`unknown tile: ${String(unknown)}`)
    }
  }
}

/** What a game juice has no outlet for says about itself, on its tile's sheet. */
export const NOT_MONITORED_TEXT = 'juice doesn’t monitor this game: it has no outlet in juice.'

/**
 * The map's colour key, under it: one entry per colour a tile can be, the
 * busiest first. Attract and Powered share a colour, so they share an entry;
 * `null` is a game juice doesn't monitor, which has no status.
 */
export const MAP_KEY: readonly { label: string; status: Status | null }[] = [
  ...(['playing', 'attract', 'abandoned', 'no_draw', 'off', 'unreachable'] as const).map((status) => ({
    label: status === 'attract' ? `${statusLabel('attract')} or ${statusLabel('powered')}` : statusLabel(status),
    status,
  })),
  { label: 'Not monitored by juice', status: null },
]
