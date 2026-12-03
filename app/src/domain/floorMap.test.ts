import { describe, expect, it } from 'vitest'
import type { FloorMap, Machine, Place } from '@/api/schema'
import { statusColour, STATUSES } from './status'
import { floorTiles, gameName, MAP_KEY, openTile, openedHere, rowSizes, shortenInMiddle, tileName, wrapsWithin } from './floorMap'

function place(fields: Partial<Place> & Pick<Place, 'asset_id' | 'column' | 'row'>): Place {
  return { name: `Game ${fields.asset_id}`, short_name: null, ...fields }
}

function machine(assetId: string): Machine {
  return {
    asset_id: assetId,
    name: `Machine ${assetId}`,
    year: null,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 50,
    status_since: null,
    lock_mode: null,
    pending_command: null,
  }
}

describe('floorTiles', () => {
  const map: FloorMap = {
    columns: 3,
    rows: 2,
    places: [place({ asset_id: 'M0013', column: 1, row: 1 }), place({ asset_id: 'M0025', column: 3, row: 2 })],
  }

  it('makes a game juice has a machine for a machine tile, and the rest not monitored', () => {
    const blackout = machine('M0013')
    expect(floorTiles(map, [blackout, machine('M0099')])).toEqual([
      { kind: 'machine', place: map.places[0], machine: blackout },
      { kind: 'not_monitored', place: map.places[1] },
    ])
  })

  it('leaves out a machine with no place: the map only draws what stands somewhere', () => {
    expect(floorTiles(map, [machine('M0099')]).map((tile) => tile.place.asset_id)).toEqual(['M0013', 'M0025'])
  })
})

describe('tileName', () => {
  it("is FlipFix's short name when it has one", () => {
    expect(tileName(place({ asset_id: 'M0018', column: 1, row: 1, name: 'Godzilla (Premium)', short_name: 'Godzilla' }))).toBe(
      'Godzilla',
    )
  })

  it("is FlipFix's name otherwise", () => {
    expect(tileName(place({ asset_id: 'M0013', column: 1, row: 1, name: 'Blackout' }))).toBe('Blackout')
  })

  it('is the asset tag for a game nobody has named yet', () => {
    expect(tileName(place({ asset_id: 'M0099', column: 1, row: 1, name: null }))).toBe('M0099')
  })
})

describe('shortenInMiddle', () => {
  // A stand-in for the browser's measurement: a name fits in `n` characters.
  const within = (n: number) => (text: string) => text.length <= n

  it('leaves a name that fits alone', () => {
    expect(shortenInMiddle('Blackout', within(8))).toBe('Blackout')
  })

  it('keeps the beginning and the end, with an ellipsis between', () => {
    expect(shortenInMiddle('Indiana Jones: The Pinball Adventure', within(20))).toBe('Indiana Jo…Adventure')
  })

  it('keeps as much of each end as fits', () => {
    expect(shortenInMiddle('The Getaway: High Speed II', within(16))).toBe('The Geta…peed II')
    // One more from each end would be "Reveng…m Mars", 13: too long.
    expect(shortenInMiddle('Revenge From Mars', within(12))).toBe('Reveng…Mars')
  })

  it('drops the spaces beside the ellipsis', () => {
    expect(shortenInMiddle('Revenge From Mars', within(10))).toBe('Reven…Mars')
    expect(shortenInMiddle('Twilight Zone', within(9))).toBe('Twil…Zone')
  })

  it('is just the ellipsis when nothing else fits', () => {
    expect(shortenInMiddle('Blackout', within(1))).toBe('…')
  })
})

describe('rowSizes', () => {
  it('draws a row with no game in it at half height', () => {
    const map: FloorMap = {
      columns: 2,
      rows: 4,
      places: [place({ asset_id: 'M0001', column: 1, row: 1 }), place({ asset_id: 'M0002', column: 2, row: 3 })],
    }
    expect(rowSizes(map)).toEqual(['game', 'empty', 'game', 'empty'])
  })
})

describe('wrapsWithin', () => {
  // A line holds 8 characters.
  const onALine = (text: string) => text.length <= 8

  it('fits a name on one line', () => {
    expect(wrapsWithin('Blackout', 1, onALine)).toBe(true)
  })

  it('wraps a name at its spaces', () => {
    expect(wrapsWithin('Revenge From Mars', 1, onALine)).toBe(false)
    // "Revenge" / "From" / "Mars": no two of them share a line of 8.
    expect(wrapsWithin('Revenge From Mars', 2, onALine)).toBe(false)
    expect(wrapsWithin('Revenge From Mars', 3, onALine)).toBe(true)
    // "Twilight" / "Zone"
    expect(wrapsWithin('Twilight Zone', 2, onALine)).toBe(true)
  })

  it('fills a line before starting the next', () => {
    // "Ms. Pac" / "Man": the short words share a line.
    expect(wrapsWithin('Ms. Pac Man', 2, onALine)).toBe(true)
  })

  it('never fits a word too long for a line on its own', () => {
    expect(wrapsWithin('Centipede', 2, onALine)).toBe(false)
    expect(wrapsWithin('Fun Centipede', 2, onALine)).toBe(false)
  })

  it('takes a shortened name as it is, ellipsis and all', () => {
    expect(wrapsWithin('Indi…ure', 1, onALine)).toBe(true)
  })
})

describe('openTile', () => {
  const MAP: FloorMap = { columns: 2, rows: 1, places: [place({ asset_id: 'M1', column: 1, row: 1 }), place({ asset_id: 'M2', column: 2, row: 1 })] }
  const tiles = floorTiles(MAP, [machine('M1')])

  it('is the tile for the game in the address', () => {
    expect(openTile(tiles, 'M2')?.place.asset_id).toBe('M2')
  })

  it('is none when the address names no game', () => {
    expect(openTile(tiles, null)).toBeNull()
  })

  it('is none for a game that is not on the map', () => {
    expect(openTile(tiles, 'M9')).toBeNull()
  })
})

describe('gameName', () => {
  /** The one tile on a one-game map. */
  function only(map: FloorMap, machines: Machine[]) {
    const [tile] = floorTiles(map, machines)
    if (!tile) throw new Error('no tile')
    return tile
  }

  it("is juice's name for a juice game, in full", () => {
    const tile = only(
      { columns: 1, rows: 1, places: [place({ asset_id: 'M1', column: 1, row: 1, name: 'Godzilla (Premium)', short_name: 'Godzilla' })] },
      [machine('M1')],
    )
    expect(gameName(tile)).toBe('Machine M1')
  })

  it("is FlipFix's full name for a game juice doesn't monitor, not the short one", () => {
    const tile = only(
      { columns: 1, rows: 1, places: [place({ asset_id: 'M1', column: 1, row: 1, name: 'Fireball (Home)', short_name: 'Fireball' })] },
      [],
    )
    expect(gameName(tile)).toBe('Fireball (Home)')
  })

  it('is the asset tag for a game nobody has named', () => {
    const tile = only({ columns: 1, rows: 1, places: [place({ asset_id: 'M1', column: 1, row: 1, name: null })] }, [])
    expect(gameName(tile)).toBe('M1')
  })
})

describe('openedHere', () => {
  it('is true for a sheet the hub opened, which closing goes back from', () => {
    expect(openedHere({ sheet: 'opened' })).toBe(true)
  })

  it('is false for an address that arrived with the sheet open: a link, or a reload', () => {
    expect(openedHere(null)).toBe(false)
    expect(openedHere({ backTo: '/machines' })).toBe(false)
    expect(openedHere('opened')).toBe(false)
  })
})

describe('MAP_KEY', () => {
  it('has every colour a tile can be, once each, and the games juice doesn’t monitor', () => {
    const colours = MAP_KEY.flatMap((entry) => (entry.status ? [statusColour(entry.status)] : []))
    expect(new Set(colours)).toEqual(new Set(STATUSES.map(statusColour)))
    expect(colours).toHaveLength(new Set(colours).size)
    expect(MAP_KEY.filter((entry) => entry.status === null).map((entry) => entry.label)).toEqual(['Not monitored by juice'])
  })
})
