import { describe, expect, it } from 'vitest'
import type { FloorMap, Place } from '@/api/schema'
import type { Game } from '@/domain/games'
import { statusColour, STATUSES } from './status'
import { fitName, floorTiles, gameName, MAP_KEY, tileStatusText, openTile, rowSizes, shortenInMiddle, textSizes, tileNames, wrapsWithin } from './floorMap'

function place(fields: Partial<Place> & Pick<Place, 'asset_id' | 'column' | 'row'>): Place {
  return { name: `Game ${fields.asset_id}`, short_name: null, ...fields }
}

function game(assetId: string): Game {
  return {
    asset_id: assetId,
    name: `Game ${assetId}`,
    year: null,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 50,
    status_since: null,
    lock_mode: null,
    lock_message: null,
    locked_since: null,
    pending_command: null,
  }
}

describe('floorTiles', () => {
  const map: FloorMap = {
    columns: 3,
    rows: 2,
    places: [place({ asset_id: 'M0013', column: 1, row: 1 }), place({ asset_id: 'M0025', column: 3, row: 2 })],
    version: 'v1',
    unplaced: [],
  }

  it('makes a game juice monitors a monitored tile, and the rest not monitored', () => {
    const blackout = game('M0013')
    expect(floorTiles(map, [blackout, game('M0099')])).toEqual([
      { kind: 'monitored', place: map.places[0], game: blackout },
      { kind: 'not_monitored', place: map.places[1] },
    ])
  })

  it('leaves out a game with no place: the map only draws what stands somewhere', () => {
    expect(floorTiles(map, [game('M0099')]).map((tile) => tile.place.asset_id)).toEqual(['M0013', 'M0025'])
  })
})

describe('tileNames', () => {
  // What each tile says, from its place alone: one place on the map.
  const named = (fields: Partial<Place>) => tileNames([place({ asset_id: 'M0001', column: 1, row: 1, ...fields })]).get('M0001')

  it("is FlipFix's short name when it has one", () => {
    expect(named({ name: 'Godzilla (Premium)', short_name: 'Godzilla' })).toBe('Godzilla')
  })

  it("is FlipFix's name otherwise", () => {
    expect(named({ name: 'Blackout' })).toBe('Blackout')
  })

  it('is the asset tag for a game nobody has named yet', () => {
    expect(named({ name: null })).toBe('M0001')
  })

  it('drops a leading The', () => {
    expect(named({ name: 'The Addams Family' })).toBe('Addams Family')
    expect(named({ name: 'The Getaway: High Speed II' })).toBe('Getaway: High Speed II')
    expect(named({ name: 'The Getaway: High Speed II', short_name: 'The Getaway' })).toBe('Getaway')
    // Only a leading one, and only the word.
    expect(named({ name: 'Theatre of Magic' })).toBe('Theatre of Magic')
    expect(named({ name: 'Tales of the Arabian Nights' })).toBe('Tales of the Arabian Nights')
  })

  it('drops what is in brackets', () => {
    expect(named({ name: 'Centipede (Arcade)' })).toBe('Centipede')
    expect(named({ name: 'Duck Locker (Claw Machine)' })).toBe('Duck Locker')
    expect(named({ name: 'The Addams Family (Coin Op)' })).toBe('Addams Family')
  })

  it('keeps a name that would be left with nothing', () => {
    expect(named({ name: '(Untitled)' })).toBe('(Untitled)')
    expect(named({ name: 'The' })).toBe('The')
  })

  it('keeps the whole name of two games that would otherwise read the same', () => {
    const names = tileNames([
      place({ asset_id: 'M0102', column: 1, row: 1, name: 'Fireball (EM)', short_name: 'Fireball' }),
      place({ asset_id: 'M0103', column: 2, row: 1, name: 'Fireball (Home Edition)', short_name: 'Fireball (Home)' }),
      place({ asset_id: 'M0201', column: 3, row: 1, name: 'Godzilla (Pro)' }),
      place({ asset_id: 'M0202', column: 4, row: 1, name: 'Godzilla (Premium)' }),
      place({ asset_id: 'M0023', column: 5, row: 1, name: 'Centipede (Arcade)' }),
    ])
    expect([...names.values()]).toEqual(['Fireball', 'Fireball (Home)', 'Godzilla (Pro)', 'Godzilla (Premium)', 'Centipede'])
  })

  it('keeps names apart when a whole name matches another game\'s shorter one', () => {
    // "Shadow" twice, so both keep their whole names; and then "The Shadow"
    // is also what the third game's shorter name reads.
    const names = tileNames([
      place({ asset_id: 'M0301', column: 1, row: 1, name: 'The Shadow' }),
      place({ asset_id: 'M0302', column: 2, row: 1, name: 'Shadow (Gold)' }),
      place({ asset_id: 'M0303', column: 3, row: 1, name: '(1994) The Shadow' }),
    ])
    expect([...names.values()]).toEqual(['The Shadow', 'Shadow (Gold)', '(1994) The Shadow'])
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
      version: 'v1',
      unplaced: [],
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

describe('fitName', () => {
  // A tile's text sizes, largest first: smaller text holds more on a line, and
  // may leave room for another line.
  const size = (px: number, lines: number, characters: number) => ({ px, lines, fitsOnALine: (text: string) => text.length <= characters })
  const SIZES = [size(12, 2, 8), size(11, 2, 9), size(10, 3, 10)] as const

  it('keeps the largest size for a name that fits it', () => {
    expect(fitName('Twilight Zone', SIZES)).toEqual({ size: SIZES[0], shown: 'Twilight Zone' })
  })

  it('takes the largest smaller size at which a word too wide for the tile fits', () => {
    expect(fitName('Centipede', SIZES)).toEqual({ size: SIZES[1], shown: 'Centipede' })
  })

  it('takes a smaller size that leaves room for another line', () => {
    // "Cactus" / "Canyon" / "Continued": no two share a line, so three lines, which only the smallest has.
    expect(fitName('Cactus Canyon Continued', SIZES)).toEqual({ size: SIZES[2], shown: 'Cactus Canyon Continued' })
  })

  it('shortens a name in the middle, at the smallest size, only when no size holds it whole', () => {
    // Shortened, it is one word, on one line of 10: more of it than the largest size's "Indi…ure".
    expect(fitName('Indiana Jones: The Pinball Adventure', SIZES)).toEqual({ size: SIZES[2], shown: 'India…ture' })
  })
})

describe('textSizes', () => {
  it("is the map's own size, then half a pixel smaller at a time, down to the smallest", () => {
    expect(textSizes(12, 10)).toEqual([12, 11.5, 11, 10.5, 10])
  })

  it('starts from a size between the steps, and still ends on the smallest', () => {
    expect(textSizes(13.25, 12)).toEqual([13.25, 12.75, 12.25, 12])
  })

  it("is just the map's own size when that is the smallest already", () => {
    expect(textSizes(10, 10)).toEqual([10])
    expect(textSizes(9, 10)).toEqual([9])
  })
})

describe('openTile', () => {
  const MAP: FloorMap = { columns: 2, rows: 1, places: [place({ asset_id: 'M1', column: 1, row: 1 }), place({ asset_id: 'M2', column: 2, row: 1 })], version: 'v1', unplaced: [] }
  const tiles = floorTiles(MAP, [game('M1')])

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
  function only(onlyPlace: Place, games: Game[]) {
    const [tile] = floorTiles({ columns: 1, rows: 1, places: [onlyPlace], version: 'v1', unplaced: [] }, games)
    if (!tile) throw new Error('no tile')
    return tile
  }

  it("is juice's name for a juice game, in full", () => {
    const tile = only(place({ asset_id: 'M1', column: 1, row: 1, name: 'Godzilla (Premium)', short_name: 'Godzilla' }),
      [game('M1')],
    )
    expect(gameName(tile)).toBe('Game M1')
  })

  it("is FlipFix's full name for a game juice doesn't monitor, not the short one", () => {
    const tile = only(place({ asset_id: 'M1', column: 1, row: 1, name: 'Fireball (Home)', short_name: 'Fireball' }),
      [],
    )
    expect(gameName(tile)).toBe('Fireball (Home)')
  })

  it('is the asset tag for a game nobody has named', () => {
    const tile = only(place({ asset_id: 'M1', column: 1, row: 1, name: null }), [])
    expect(gameName(tile)).toBe('M1')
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

describe('tileStatusText', () => {
  it('says a game’s status after its name, and its lock if it has one', () => {
    expect(tileStatusText({ ...game('M0001'), status: 'playing' })).toBe(', Playing')
    expect(tileStatusText({ ...game('M0001'), status: 'off', lock_mode: 'off' })).toBe(', Off, locked off')
    expect(tileStatusText({ ...game('M0001'), status: 'powered', lock_mode: 'on' })).toBe(', Powered, locked on')
  })
})
