import { describe, expect, it } from 'vitest'
import type { FloorMap } from '@/api/schema'
import { outlet, place, strip, withGame } from '@/test-strips'
import {
  gameOutlet,
  looseEnds,
  looseEndText,
  looseEndsSummary,
  openOutletsNearest,
  plugInPath,
} from './looseEnds'

// The room: Row 1's games at the top left, Row 2's at the bottom right, Far
// Row's at the bottom left. The new game, Gorgar, stands at the bottom right.
const PLACES = [
  place('M0001', 'Comet', 1, 1),
  place('M0002', 'Cyclone', 1, 2),
  place('M0003', 'Eight Ball', 4, 9),
  place('M0004', 'Firepower', 1, 9),
  place('M0010', 'Gorgar', 4, 10),
]
const ROW_1 = strip('A', 'Row 1', [withGame(1, 1, 'M0001', 'Comet'), withGame(2, 2, 'M0002', 'Cyclone'), outlet(3, 3)])
const ROW_2 = strip('B', 'Row 2', [withGame(4, 1, 'M0003', 'Eight Ball'), outlet(5, 2)])
const FAR_ROW = strip('C', 'Far Row', [withGame(6, 1, 'M0004', 'Firepower'), outlet(7, 2)])
const NOWHERE = strip('D', 'Bench', [outlet(8, 1)])
const DEAD = strip('E', 'Dead Row', [outlet(9, 1)], { status: 'unreachable' })
const FULL = strip('F', 'Full Row', [withGame(10, 1, 'M0005', 'Hokus Pokus')])
const STRIPS = [NOWHERE, DEAD, FULL, FAR_ROW, ROW_2, ROW_1]

describe('gameOutlet', () => {
  it('finds the outlet a game is on, and its strip', () => {
    expect(gameOutlet(STRIPS, 'M0003')).toEqual({ strip: ROW_2, outlet: ROW_2.outlets[0] })
  })

  it('is null for a game on no outlet', () => {
    expect(gameOutlet(STRIPS, 'M0010')).toBeNull()
  })
})

describe('openOutletsNearest', () => {
  it('puts the strip whose games stand nearest the game first, saying which game', () => {
    const groups = openOutletsNearest(STRIPS, PLACES, 'M0010')
    expect(groups.map((each) => [each.strip.name, each.near])).toEqual([
      ['Row 2', 'Eight Ball'],
      ['Far Row', 'Firepower'],
      ['Row 1', 'Cyclone'],
      ['Bench', null],
    ])
  })

  it('lists only the open outlets, on strips juice can reach', () => {
    const groups = openOutletsNearest(STRIPS, PLACES, 'M0010')
    expect(groups.flatMap((each) => each.outlets.map((outlet) => outlet.plug_id))).toEqual([5, 7, 3, 8])
  })

  it('is in floor order, with no game named, for a game not on the map', () => {
    const groups = openOutletsNearest(STRIPS, PLACES, 'M0099')
    expect(groups.map((each) => [each.strip.name, each.near])).toEqual([
      ['Row 1', null],
      ['Far Row', null],
      ['Row 2', null],
      ['Bench', null],
    ])
  })
})

describe('looseEnds', () => {
  const map: FloorMap = { columns: 4, rows: 10, version: 'v', places: PLACES, unplaced: [] }

  it('finds games on the map on no outlet, games on an outlet off the map, and labels naming an unknown game', () => {
    const tagged = strip('G', 'Tagged Row', [outlet(11, 1, { alias: 'Old Game - M0777' }), outlet(12, 2, { alias: 'West Neon' })])
    expect(looseEnds(map, [...STRIPS, tagged])).toEqual([
      { kind: 'no_outlet', assetId: 'M0010', name: 'Gorgar' },
      { kind: 'not_on_map', assetId: 'M0005', name: 'Hokus Pokus', where: 'Full Row, outlet 1', stripPath: '/outlets/F' },
      { kind: 'unknown_game', label: 'Old Game - M0777', where: 'Tagged Row, outlet 1', stripPath: '/outlets/G' },
    ])
  })

  it('is empty when the map and the outlets agree', () => {
    expect(looseEnds({ ...map, places: PLACES.slice(0, 4) }, [ROW_1, ROW_2, FAR_ROW])).toEqual([])
  })

  it('sums them up, kind by kind', () => {
    const tagged = strip('G', 'Tagged Row', [outlet(11, 1, { alias: 'Old Game - M0777' }), outlet(12, 2, { alias: 'Gone - M0778' })])
    expect(looseEndsSummary(looseEnds(map, [...STRIPS, tagged]))).toBe('1 game on no outlet · 1 game not on the map · 2 labels for no game')
    expect(looseEndsSummary([{ kind: 'no_outlet', assetId: 'M1', name: 'a' }, { kind: 'no_outlet', assetId: 'M2', name: 'b' }])).toBe('2 games on no outlet')
  })

  it('says each one', () => {
    expect(looseEndText({ kind: 'no_outlet', assetId: 'M1', name: 'Gorgar' })).toBe('On the floor map, on no outlet')
    expect(looseEndText({ kind: 'not_on_map', assetId: 'M1', name: 'Gorgar', where: 'Row 1, outlet 2', stripPath: '/outlets/A' })).toBe(
      'On Row 1, outlet 2, not on the floor map',
    )
    expect(looseEndText({ kind: 'unknown_game', label: 'x - M7', where: 'Row 1, outlet 2', stripPath: '/outlets/A' })).toBe(
      'Row 1, outlet 2 is labelled for a game FlipFix doesn’t have',
    )
  })
})

describe('plugInPath', () => {
  it('is the Plug in screen for the game', () => {
    expect(plugInPath('M0010')).toBe('/outlets/plug-in/M0010')
  })
})
