import { describe, expect, it } from 'vitest'
import type { FloorMap } from '@/api/schema'
import {
  changes,
  changeWhere,
  drop,
  everyGame,
  keptDraft,
  placedFrom,
  placesToSave,
  movedSaid,
  putAt,
  replace,
  replacedSaid,
  refusedSaid,
  sameSpot,
  scrollStep,
  spotState,
  spotName,
  spotUnderPointer,
  takeOff,
  type Placed,
} from './floorEdit'

const ROOM = { columns: 6, rows: 18 }

/** A layout from spot names: { A: 'B2' } puts game A at column B, row 2. */
function placed(spots: Record<string, string>): Placed {
  return Object.fromEntries(
    Object.entries(spots).map(([id, name]) => [id, { column: 'ABCDEF'.indexOf(name.charAt(0)) + 1, row: Number(name.slice(1)) }]),
  )
}

/** Where each game stands, by spot name, after a drop that moved them. */
function spotsAfter(result: ReturnType<typeof drop>): Record<string, string> {
  if (result.kind !== 'move') throw new Error(`expected a move, got ${result.kind}`)
  return Object.fromEntries(Object.entries(result.placed).map(([id, spot]) => [id, spotName(spot)]))
}

const at = (name: string) => placed({ x: name }).x!

describe('spotName', () => {
  it('names a spot by its column letter and its row', () => {
    expect(spotName({ column: 1, row: 1 })).toBe('A1')
    expect(spotName({ column: 6, row: 18 })).toBe('F18')
  })
})

describe('drop', () => {
  it('moves a game to an empty spot', () => {
    expect(spotsAfter(drop(ROOM, placed({ A: 'B2' }), 'A', at('D7')))).toEqual({ A: 'D7' })
  })

  it('pushes the games in the way one step on, in the direction of the drag, up to the first empty spot', () => {
    // A, B, C in a column with a space below C: drag A onto B, and B and C move down one.
    const result = drop(ROOM, placed({ A: 'B2', B: 'B3', C: 'B4' }), 'A', at('B3'))
    expect(spotsAfter(result)).toEqual({ A: 'B3', B: 'B4', C: 'B5' })
    expect(result.kind === 'move' && result.pushed).toEqual(['B', 'C'])
  })

  it('pushes up, left and right as well as down', () => {
    expect(spotsAfter(drop(ROOM, placed({ A: 'B9', B: 'B5', C: 'B4' }), 'A', at('B5')))).toEqual({ A: 'B5', B: 'B4', C: 'B3' })
    expect(spotsAfter(drop(ROOM, placed({ A: 'A1', B: 'C1', C: 'D1' }), 'A', at('C1')))).toEqual({ A: 'C1', B: 'D1', C: 'E1' })
    expect(spotsAfter(drop(ROOM, placed({ A: 'F1', B: 'C1' }), 'A', at('C1')))).toEqual({ A: 'C1', B: 'B1' })
  })

  it('pushes only the games in the way, and stops at the first empty spot', () => {
    expect(spotsAfter(drop(ROOM, placed({ A: 'B2', B: 'B3', C: 'B5' }), 'A', at('B3')))).toEqual({ A: 'B3', B: 'B4', C: 'B5' })
  })

  it('counts the dragged game’s own spot as empty', () => {
    // A one step above B, dragged onto it: B moves down, into nothing of A's.
    expect(spotsAfter(drop(ROOM, placed({ A: 'B2', B: 'B3' }), 'A', at('B3')))).toEqual({ A: 'B3', B: 'B4' })
  })

  it('pushes along the drag’s main direction when it is diagonal, and along the rows when it is exactly so', () => {
    // Three columns right and one row down: mostly rightward.
    expect(spotsAfter(drop(ROOM, placed({ A: 'A2', B: 'D3' }), 'A', at('D3')))).toEqual({ A: 'D3', B: 'E3' })
    // One across, three down: mostly downward.
    expect(spotsAfter(drop(ROOM, placed({ A: 'A2', B: 'B5' }), 'A', at('B5')))).toEqual({ A: 'B5', B: 'B6' })
    // As far across as down: down the rows.
    expect(spotsAfter(drop(ROOM, placed({ A: 'A2', B: 'C4' }), 'A', at('C4')))).toEqual({ A: 'C4', B: 'C5' })
  })

  it('refuses a push that reaches the wall with no empty spot, naming the game against it', () => {
    expect(drop(ROOM, placed({ A: 'B15', B: 'B16', C: 'B17', D: 'B18' }), 'A', at('B16'))).toEqual({
      kind: 'refused',
      against: 'D',
    })
    expect(drop(ROOM, placed({ A: 'D1', B: 'E1', C: 'F1' }), 'A', at('F1'))).toEqual({ kind: 'refused', against: 'C' })
  })

  it('tries no other direction when the wall is reached', () => {
    // B18 is the bottom row; B17 above it, and A beside B. Plenty of room sideways, none down.
    expect(drop(ROOM, placed({ A: 'B17', B: 'B18' }), 'A', at('B18'))).toEqual({ kind: 'refused', against: 'B' })
  })

  it('does nothing for a game let go where it stands', () => {
    expect(drop(ROOM, placed({ A: 'B2' }), 'A', at('B2'))).toEqual({ kind: 'nothing' })
  })

  it('leaves the layout it was given as it was', () => {
    const before = placed({ A: 'B2', B: 'B3' })
    const copy = structuredClone(before)
    drop(ROOM, before, 'A', at('B3'))
    expect(before).toEqual(copy)
  })
})

describe('putAt and takeOff', () => {
  it('puts a game not on the map in an empty spot', () => {
    expect(putAt(placed({ A: 'B2' }), 'N', at('C4'))).toEqual(placed({ A: 'B2', N: 'C4' }))
  })

  it('moves a game already on the map to the spot', () => {
    expect(putAt(placed({ A: 'B2' }), 'A', at('C4'))).toEqual(placed({ A: 'C4' }))
  })

  it('takes a game off the map', () => {
    expect(takeOff(placed({ A: 'B2', B: 'B3' }), 'A')).toEqual(placed({ B: 'B3' }))
  })
})

describe('replace', () => {
  it('puts the new game at the old one’s spot and takes the old one off', () => {
    expect(replace(placed({ A: 'B2', B: 'B3' }), 'A', 'N')).toEqual(placed({ N: 'B2', B: 'B3' }))
  })

  it('moves the new game there when it is on the map already', () => {
    expect(replace(placed({ A: 'B2', B: 'B3' }), 'A', 'B')).toEqual(placed({ B: 'B2' }))
  })

  it('changes nothing for the game itself, or one not on the map', () => {
    const before = placed({ A: 'B2' })
    expect(replace(before, 'A', 'A')).toBe(before)
    expect(replace(before, 'Z', 'N')).toBe(before)
  })
})

describe('changes', () => {
  it('lists each game that moved, was put on the map or taken off it, in the order of the spots they end at', () => {
    const saved = placed({ A: 'B2', B: 'B3', C: 'C9', D: 'A1' })
    const draft = placed({ A: 'B3', B: 'B4', N: 'A2', D: 'A1' })
    expect(changes(saved, draft)).toEqual([
      { asset_id: 'N', kind: 'placed', to: at('A2') },
      { asset_id: 'A', kind: 'moved', from: at('B2'), to: at('B3') },
      { asset_id: 'B', kind: 'moved', from: at('B3'), to: at('B4') },
      { asset_id: 'C', kind: 'taken_off', from: at('C9') },
    ])
  })

  it('is empty when the draft is the layout saved, however it got there', () => {
    expect(changes(placed({ A: 'B2' }), takeOff(putAt(placed({ A: 'B2' }), 'N', at('C1')), 'N'))).toEqual([])
  })
})

describe('placedFrom and placesToSave', () => {
  it('reads the places off the map, and gives them back as a save carries them', () => {
    const map: FloorMap = {
      columns: 6,
      rows: 18,
      places: [{ asset_id: 'M1', column: 2, row: 3, name: 'Godzilla', short_name: null }],
      version: 'v1',
      unplaced: [],
    }
    expect(placedFrom(map)).toEqual({ M1: { column: 2, row: 3 } })
    expect(placesToSave(placedFrom(map))).toEqual([{ asset_id: 'M1', column: 2, row: 3 }])
  })
})

describe('spotUnderPointer', () => {
  // A 2 × 3 room drawn 100 px across and 150 down, 10 px between spots: spots
  // are 45 px across and about 43 down.
  const grid = { left: 20, top: 200, width: 100, height: 150 }
  const room = { columns: 2, rows: 3 }

  it('is the spot the pointer is over, from where the map is on the screen', () => {
    expect(spotUnderPointer(grid, room, 10, 25, 210)).toEqual({ column: 1, row: 1 })
    expect(spotUnderPointer(grid, room, 10, 119, 349)).toEqual({ column: 2, row: 3 })
  })

  it('counts the gap after a spot as part of it, so the pointer never falls between two', () => {
    expect(spotUnderPointer(grid, room, 10, 66, 210)).toEqual({ column: 1, row: 1 })
  })

  it('is no spot off the map', () => {
    expect(spotUnderPointer(grid, room, 10, 19, 210)).toBeNull()
    expect(spotUnderPointer(grid, room, 10, 120, 210)).toBeNull()
    expect(spotUnderPointer(grid, room, 10, 25, 199)).toBeNull()
    expect(spotUnderPointer(grid, room, 10, 25, 350)).toBeNull()
  })

  it('follows the map as the page scrolls under a pointer held still', () => {
    // The same pointer, the map 100 px further up the screen: a spot further down the room.
    expect(spotUnderPointer({ ...grid, top: 100 }, room, 10, 25, 210)).toEqual({ column: 1, row: 3 })
  })
})

describe('scrollStep', () => {
  // The part of the screen the map scrolls in: below the header, above the bars.
  const view = { top: 56, bottom: 700 }

  it('is still away from the edges', () => {
    expect(scrollStep(view, 400)).toBe(0)
  })

  it('scrolls up near the top edge and down near the bottom, faster the nearer', () => {
    expect(scrollStep(view, 100)).toBeLessThan(0)
    expect(scrollStep(view, 650)).toBeGreaterThan(0)
    expect(scrollStep(view, 690)).toBeGreaterThan(scrollStep(view, 650))
    expect(scrollStep(view, 60)).toBeLessThan(scrollStep(view, 100))
  })

  it('goes at full speed past an edge, over the header or the bars', () => {
    expect(scrollStep(view, 20)).toBe(-scrollStep(view, 840))
    expect(scrollStep(view, 840)).toBe(scrollStep(view, 701))
  })
})

describe('changeWhere', () => {
  it('says where a game went, from where', () => {
    expect(changeWhere({ asset_id: 'A', kind: 'moved', from: at('B2'), to: at('B3') })).toBe('B2 → B3')
    expect(changeWhere({ asset_id: 'A', kind: 'placed', to: at('C4') })).toBe('off the map → C4')
    expect(changeWhere({ asset_id: 'A', kind: 'taken_off', from: at('A1') })).toBe('A1 → off the map')
  })
})

describe('everyGame', () => {
  it('is every FlipFix game, on the map or not, by name, then asset tag for a game with none', () => {
    const map: FloorMap = {
      columns: 2,
      rows: 2,
      places: [
        { asset_id: 'M2', column: 1, row: 1, name: 'Godzilla (Premium)', short_name: 'Godzilla' },
        { asset_id: 'M9', column: 2, row: 1, name: null, short_name: null },
      ],
      version: 'v1',
      unplaced: [{ asset_id: 'M1', name: 'The Addams Family', short_name: null }],
    }
    expect(everyGame(map)).toEqual([
      { asset_id: 'M2', name: 'Godzilla (Premium)', short_name: 'Godzilla' },
      { asset_id: 'M9', name: null, short_name: null },
      { asset_id: 'M1', name: 'The Addams Family', short_name: null },
    ])
  })
})

describe('sameSpot', () => {
  it('is the same column and row, and no spot is the same as another', () => {
    expect(sameSpot(at('B2'), at('B2'))).toBe(true)
    expect(sameSpot(at('B2'), at('B3'))).toBe(false)
    expect(sameSpot(at('B2'), undefined)).toBe(false)
    expect(sameSpot(undefined, undefined)).toBe(false)
  })
})

describe('spotState', () => {
  const saved = placed({ A: 'B2', B: 'B3', C: 'B4' })

  it('is the game standing there, and whether it has changed since the layout saved', () => {
    const draft = placed({ A: 'C2', B: 'B3', C: 'B4' })
    expect(spotState({ saved, placed: draft, dragging: null, preview: null }, at('C2'))).toEqual({
      assetId: 'A',
      changed: true,
      lifted: false,
      pushed: false,
      target: null,
    })
    expect(spotState({ saved, placed: draft, dragging: null, preview: null }, at('B2')).assetId).toBeNull()
  })

  it('shows a drag’s preview: the game where it would land, and those it would push, changed', () => {
    const dragging = { assetId: 'A', over: at('B3') }
    const preview = drop(ROOM, saved, 'A', at('B3'))
    const state = (name: string) => spotState({ saved, placed: saved, dragging, preview }, at(name))
    expect(state('B3')).toEqual({ assetId: 'A', changed: true, lifted: false, pushed: false, target: 'drop' })
    expect(state('B4')).toEqual({ assetId: 'B', changed: true, lifted: false, pushed: true, target: null })
    expect(state('B5')).toEqual({ assetId: 'C', changed: true, lifted: false, pushed: true, target: null })
  })

  it('keeps a lifted game in its own spot, as it is in the draft, until it is let go', () => {
    const dragging = { assetId: 'A', over: at('B3') }
    const preview = drop(ROOM, saved, 'A', at('B3'))
    expect(spotState({ saved, placed: saved, dragging, preview }, at('B2'))).toEqual({
      assetId: 'A',
      changed: false,
      lifted: true,
      pushed: false,
      target: null,
    })
  })

  it('marks a refused drop on the spot it was aimed at, and draws nothing moved', () => {
    const full = placed({ A: 'B16', B: 'B17', C: 'B18' })
    const dragging = { assetId: 'A', over: at('B17') }
    const preview = drop(ROOM, full, 'A', at('B17'))
    const state = (name: string) => spotState({ saved: full, placed: full, dragging, preview }, at(name))
    expect(state('B17')).toEqual({ assetId: 'B', changed: false, lifted: false, pushed: false, target: 'refused' })
    expect(state('B18').changed).toBe(false)
  })
})

describe('what the bar says', () => {
  const name = (id: string) => ({ A: 'Ballyhoo', B: 'Roto Pool', C: 'Gorgar' })[id] ?? id

  it('says where a game moved, and which it pushed', () => {
    expect(movedSaid(name, 'A', at('B2'), at('B3'), [])).toBe('Ballyhoo B2 → B3.')
    expect(movedSaid(name, 'A', at('B2'), at('B3'), ['B', 'C'])).toBe('Ballyhoo B2 → B3, pushing Roto Pool and Gorgar.')
    expect(movedSaid(name, 'A', undefined, at('C4'), [])).toBe('Ballyhoo put at C4.')
  })

  it('says which game replaced which, and where', () => {
    expect(replacedSaid(name, 'A', 'B', at('B2'))).toBe('Roto Pool replaces Ballyhoo at B2.')
  })

  it('says which game is against the wall', () => {
    expect(refusedSaid(name, 'B')).toBe('Can’t move Roto Pool: it is against the wall.')
  })
})

describe('keptDraft', () => {
  const base: FloorMap = {
    columns: 2,
    rows: 2,
    places: [{ asset_id: 'M1', column: 1, row: 1, name: 'Godzilla', short_name: null }],
    version: 'v1',
    unplaced: [],
  }
  const kept = { actor: 'dana@example.org', base, placed: { M1: { column: 2, row: 2 } } }

  it('is the draft this person kept in this tab', () => {
    expect(keptDraft(kept, 'dana@example.org')).toEqual({ base, placed: { M1: { column: 2, row: 2 } } })
  })

  it('is nothing for someone else signed in on the same tab', () => {
    expect(keptDraft(kept, 'sam@example.org')).toBeNull()
  })

  it('is nothing for anything that isn’t a draft as this build keeps one', () => {
    for (const broken of [
      null,
      'draft',
      {},
      { ...kept, base: { ...base, places: 'many' } },
      { ...kept, base: { ...base, version: 3 } },
      { ...kept, base: { ...base, columns: '6' } },
      { ...kept, base: { ...base, unplaced: undefined } },
      { ...kept, placed: { M1: { column: 'B', row: 2 } } },
      { ...kept, placed: [] },
    ]) {
      expect(keptDraft(broken, 'dana@example.org')).toBeNull()
    }
  })
})
