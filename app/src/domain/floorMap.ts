// The floor map (docs/app-v2/floor_map.md): the room as a grid, every game in
// the place it stands, as plain functions.
import type { FloorMap, Machine, Place } from '@/api/schema'
import { statusLabel, type Status } from './status'

/**
 * One game on the map. A game juice has a machine for has a status; one it
 * doesn't is "not monitored", which is not a status: it simply has none.
 */
export type Tile = { kind: 'machine'; place: Place; machine: Machine } | { kind: 'not_monitored'; place: Place }

/**
 * Every place on the map, joined to juice's machines by asset tag. Whether
 * juice controls a game is read from the machines, not the map: it changes
 * whenever an outlet is relabelled, and the machines are re-read when it does.
 */
export function floorTiles(map: FloorMap, machines: readonly Machine[]): Tile[] {
  const byAssetId = new Map(machines.map((machine) => [machine.asset_id, machine]))
  return map.places.map((place) => {
    const machine = byAssetId.get(place.asset_id)
    return machine ? { kind: 'machine', place, machine } : { kind: 'not_monitored', place }
  })
}

/** What a tile says: FlipFix's short name, else its name, else the asset tag for a game nobody has named. */
export function tileName(place: Place): string {
  return place.short_name ?? place.name ?? place.asset_id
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

/** A game's name in full, as its sheet heads it: never the short one a tile makes do with. */
export function gameName(tile: Tile): string {
  switch (tile.kind) {
    case 'machine':
      return tile.machine.name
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

/** What the hub puts in the navigation's state when it opens a sheet. */
export const OPENED_HERE = { sheet: 'opened' } as const

/**
 * Whether the hub opened this sheet itself, so closing it goes back a step
 * (and the phone's back gesture does the same). One that came with the
 * address, from a link, is closed by taking the game out of the address:
 * going back would leave the app.
 */
export function openedHere(state: unknown): boolean {
  return typeof state === 'object' && state !== null && 'sheet' in state && state.sheet === OPENED_HERE.sheet
}
