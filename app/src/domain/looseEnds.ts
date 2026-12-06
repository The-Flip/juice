// Where the floor map and the outlets disagree (docs/app-v2/outlet_assignment.md,
// step 9): a game put on the map that is plugged into nothing juice knows, a
// game on an outlet that stands nowhere on the map, a label naming a game
// FlipFix doesn't have. And where a game can be plugged in, nearest first.
import type { FloorMap, Place } from '@/api/schema'
import { openOutletsByStrip, outletWhere } from './relabels'
import { stripPath, stripsInFloorOrder, type Outlet, type Strip } from './strips'

/** The outlet a game is on, and its strip; null when it is on none. */
export function gameOutlet(strips: readonly Strip[], assetId: string): { strip: Strip; outlet: Outlet } | null {
  for (const strip of strips) {
    const outlet = strip.outlets.find((each) => each.machine?.asset_id === assetId)
    if (outlet) return { strip, outlet }
  }
  return null
}

/** Open outlets on one strip, and the strip's game on the map nearest the game being plugged in, if both are on it. */
export interface NearbyOutlets {
  strip: Strip
  outlets: Outlet[]
  near: string | null
}

/**
 * Where a game can be plugged in: every outlet with no game on a strip juice
 * can reach, the strip nearest the game first. Near is counted in spots of
 * the map, rows and columns apart, to the strip's nearest game on it. Strips
 * with no game on the map come after, and everything is in floor order when
 * the game itself isn't on the map.
 */
export function openOutletsNearest(strips: readonly Strip[], places: readonly Place[], assetId: string): NearbyOutlets[] {
  const here = places.find((place) => place.asset_id === assetId) ?? null
  const groups = openOutletsByStrip(strips, places).map(({ strip, outlets }) => ({ strip, outlets, nearest: here && nearestGame(strip, places, here) }))
  // A stable sort: equally near, or not on the map, keeps floor order.
  groups.sort((a, b) => (a.nearest?.apart ?? Infinity) - (b.nearest?.apart ?? Infinity))
  return groups.map(({ strip, outlets, nearest }) => ({ strip, outlets, near: nearest?.name ?? null }))
}

function nearestGame(strip: Strip, places: readonly Place[], here: Place): { name: string; apart: number } | null {
  let best: { name: string; apart: number } | null = null
  for (const outlet of strip.outlets) {
    const place = places.find((each) => each.asset_id === outlet.machine?.asset_id)
    if (!place) continue
    const apart = Math.abs(place.row - here.row) + Math.abs(place.column - here.column)
    if (!best || apart < best.apart) best = { name: place.name ?? place.asset_id, apart }
  }
  return best
}

/** Something on the map or the outlets that the other doesn't agree with. */
export type LooseEnd =
  | { kind: 'no_outlet'; assetId: string; name: string }
  | { kind: 'not_on_map'; assetId: string; name: string; where: string; stripPath: string }
  | { kind: 'unknown_game'; label: string; where: string; stripPath: string }

// An asset tag, as juice finds one in a label (`juice/identity.py`).
const ASSET_TAG = /M\d+/

/**
 * Every loose end, games first by name, then labels by where they are: games
 * on the map on no outlet, games on an outlet not on the map, and outlets
 * whose label names a game FlipFix doesn't have (juice assigns from the
 * label, and found no game for that one).
 */
export function looseEnds(map: FloorMap, strips: readonly Strip[]): LooseEnd[] {
  const onMap = new Set(map.places.map((place) => place.asset_id))
  const games: Extract<LooseEnd, { name: string }>[] = []
  const labels: LooseEnd[] = []
  for (const place of map.places) {
    if (gameOutlet(strips, place.asset_id) === null) games.push({ kind: 'no_outlet', assetId: place.asset_id, name: place.name ?? place.asset_id })
  }
  for (const strip of stripsInFloorOrder(strips, map.places)) {
    for (const outlet of strip.outlets) {
      const where = outletWhere(strips, outlet.plug_id)
      if (outlet.machine && !onMap.has(outlet.machine.asset_id)) {
        games.push({ kind: 'not_on_map', assetId: outlet.machine.asset_id, name: outlet.machine.name, where, stripPath: stripPath(strip.device_id) })
      } else if (!outlet.machine && ASSET_TAG.test(outlet.alias)) {
        labels.push({ kind: 'unknown_game', label: outlet.alias, where, stripPath: stripPath(strip.device_id) })
      }
    }
  }
  games.sort((a, b) => a.name.localeCompare(b.name))
  return [...games, ...labels]
}

/** The loose ends in a line, kind by kind: "9 games on no outlet · 1 game not on the map". */
export function looseEndsSummary(ends: readonly LooseEnd[]): string {
  const count = (kind: LooseEnd['kind']) => ends.filter((end) => end.kind === kind).length
  const games = (n: number) => `${n} game${n === 1 ? '' : 's'}`
  const parts = [
    count('no_outlet') > 0 && `${games(count('no_outlet'))} on no outlet`,
    count('not_on_map') > 0 && `${games(count('not_on_map'))} not on the map`,
    count('unknown_game') > 0 && `${count('unknown_game')} label${count('unknown_game') === 1 ? '' : 's'} for no game`,
  ]
  return parts.filter(Boolean).join(' · ')
}

/** A loose end as the Outlets screen says it. */
export function looseEndText(end: LooseEnd): string {
  switch (end.kind) {
    case 'no_outlet':
      return 'On the floor map, on no outlet'
    case 'not_on_map':
      return `On ${end.where}, not on the floor map`
    case 'unknown_game':
      return `${end.where} is labelled for a game FlipFix doesn’t have`
    default: {
      const unknown: never = end
      throw new Error(`unknown loose end: ${JSON.stringify(unknown)}`)
    }
  }
}

/** The address of the screen that plugs a game in. */
export function plugInPath(assetId: string): string {
  return `/outlets/plug-in/${encodeURIComponent(assetId)}`
}
