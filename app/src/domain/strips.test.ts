import { describe, expect, it } from 'vitest'
import type { Outlet, Place, Strip } from '@/api/schema'
import {
  isPlug,
  labelNote,
  openOutletText,
  outletDrawText,
  outletTitle,
  stripLine,
  stripName,
  stripCounts,
  stripPlace,
  stripsInFloorOrder,
  stripDrawText,
  stripStatusText,
  whereOnStrip,
  stripSummary,
  whyNotRenamed,
} from './strips'
import { ApiError } from '@/api/client'

function outlet(n: number | null, fields: Partial<Outlet> = {}): Outlet {
  return {
    plug_id: n ?? 99,
    alias: 'Unused',
    status: 'off',
    relay: 'off',
    draw_watts: 0,
    status_since: null,
    has_emeter: true,
    machine: null,
    device_id: 'D',
    outlet: n,
    ...fields,
  }
}

function withGame(n: number, assetId: string, name: string, fields: Partial<Outlet> = {}): Outlet {
  return outlet(n, { alias: `${name} - ${assetId}`, machine: { asset_id: assetId, name }, status: 'powered', relay: 'on', draw_watts: 120, ...fields })
}

function strip(deviceId: string, name: string, outlets: Outlet[], fields: Partial<Strip> = {}): Strip {
  return {
    device_id: deviceId,
    name,
    named: true,
    kasa_name: null,
    status: 'reachable',
    since: null,
    circuit_id: null,
    sort_order: null,
    draw_watts: outlets.reduce((sum, o) => sum + (o.draw_watts ?? 0), 0),
    unmeasured_outlets: 0,
    outlets,
    ...fields,
  }
}

function place(assetId: string, column: number, row: number): Place {
  return { asset_id: assetId, column, row, name: assetId, short_name: null }
}

const PLACES = [place('M0001', 1, 6), place('M0002', 4, 1), place('M0003', 1, 4), place('M0004', 3, 12)]

describe('where a strip is', () => {
  it('is its first game from the top of the map, then from the left', () => {
    const art = strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout'), withGame(6, 'M0003', 'Push-On')])
    expect(stripPlace(art, PLACES)).toEqual({ row: 4, column: 1 })
  })

  it('is nowhere when none of its games is on the map', () => {
    expect(stripPlace(strip('T', 'Tile wall', [outlet(1), withGame(2, 'M0099', 'Gorgar')]), PLACES)).toBeNull()
  })

  it('orders the strips as the room has them, those with no place last by name', () => {
    const list = [
      strip('Z', 'Zebra', [outlet(1)]),
      strip('D', 'Double row', [withGame(1, 'M0004', 'Comet')]),
      strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout')]),
      strip('C', 'Coin-op', [withGame(1, 'M0002', 'Pokémon')]),
      strip('B', 'Back wall', [outlet(1)]),
    ]
    expect(stripsInFloorOrder(list, PLACES).map((s) => s.name)).toEqual(['Coin-op', 'Art row', 'Double row', 'Back wall', 'Zebra'])
  })

  it('draws its line through its games on the map in outlet order', () => {
    const art = strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout'), outlet(2), withGame(5, 'M0099', 'Gorgar'), withGame(6, 'M0003', 'Push-On')])
    expect(stripLine(art, PLACES)).toEqual(['M0001', 'M0003'])
  })

})

describe('a plug with one outlet', () => {
  const duck = strip('P', 'Duck Locker - M0037', [withGame(0, 'M0037', 'Duck Locker', { outlet: null })])

  it('is a plug, not a strip', () => {
    expect(isPlug(duck)).toBe(true)
    expect(isPlug(strip('A', 'Art row', [outlet(1)]))).toBe(false)
  })

  it('is called by the game on it', () => {
    expect(stripName(duck)).toBe('Duck Locker')
    expect(stripName(strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout')]))).toBe('Art row')
  })
})

describe('what the list says about a strip', () => {
  const NOW = Date.parse('2026-12-04T14:32:00+00:00')

  it('counts its games and open outlets, and what it draws', () => {
    const art = strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout'), outlet(2), outlet(3), withGame(4, 'M0003', 'Push-On')], { draw_watts: 240.4 })
    expect(stripSummary(art, NOW)).toBe('2 games · 2 open · 240 W')
  })

  it('says full when every outlet has a game, and one game in the singular', () => {
    expect(stripSummary(strip('A', 'A', [withGame(1, 'M0001', 'Blackout')], { draw_watts: 120 }), NOW)).toBe('1 game · full · 120 W')
  })

  it('says it measured nothing rather than 0 W', () => {
    expect(stripSummary(strip('A', 'A', [outlet(1, { has_emeter: false, draw_watts: null })], { draw_watts: null, unmeasured_outlets: 1 }), NOW)).toBe('0 games · 1 open · not measured')
  })

  it('says when its total leaves outlets out, rather than pass a part for the whole', () => {
    const some = strip('A', 'A', [withGame(1, 'M0001', 'Blackout'), outlet(2, { has_emeter: false, draw_watts: null })], { draw_watts: 120, unmeasured_outlets: 1 })
    expect(stripSummary(some, NOW)).toBe('1 game · 1 open · 120 W, 1 outlet not measured')
  })

  it('says it can’t reach a strip, since when, and nothing it last read', () => {
    const dead = strip('A', 'A', [withGame(1, 'M0001', 'Blackout')], { status: 'unreachable', since: '2026-12-04T14:02:00+00:00' })
    expect(stripSummary(dead, NOW)).toBe('Can’t reach it for 30 min')
  })

  it('says a plug’s status, or that no game is on it', () => {
    const duck = strip('P', 'Duck', [withGame(0, 'M0037', 'Duck Locker', { outlet: null, status: 'powered', draw_watts: null, has_emeter: false })], { draw_watts: null, unmeasured_outlets: 1 })
    expect(stripSummary(duck, NOW)).toBe('Powered · not measured')
    const spare = strip('W', 'unused w', [outlet(null, { draw_watts: null, has_emeter: false })], { draw_watts: null, unmeasured_outlets: 1 })
    expect(stripSummary(spare, NOW)).toBe('No game · not measured')
  })

  it('counts the strips, the plugs and the outlets with no game, in the singular when there is one', () => {
    const art = strip('A', 'Art row', [withGame(1, 'M0001', 'Blackout'), outlet(2), outlet(3)])
    const duck = strip('P', 'Duck', [withGame(0, 'M0037', 'Duck Locker', { outlet: null })])
    expect(stripCounts([art, art], [duck, duck])).toBe('2 strips and 2 plugs of their own. 4 outlets have no game.')
    expect(stripCounts([strip('A', 'A', [outlet(1)])], [duck])).toBe('1 strip and 1 plug of its own. 1 outlet has no game.')
    expect(stripCounts([art], [])).toBe('1 strip. 2 outlets have no game.')
  })
})

describe('an outlet', () => {
  it('is called by its place on the strip, or is the plug', () => {
    expect(outletTitle(outlet(3))).toBe('Outlet 3')
    expect(outletTitle(outlet(null))).toBe('The plug')
  })

  it('has a label worth showing only when it says what is on it', () => {
    const spares = ['', ' ', 'Unused', 'Unused 9b - 2', 'history unused ', 'Coin op unused (Plug 5)', 'Plug 3', 'Outlet 5-5']
    expect(spares.map((alias) => labelNote(outlet(1, { alias })))).toEqual(spares.map(() => null))
    expect(labelNote(outlet(1, { alias: 'West Neon' }))).toBe('West Neon')
    expect(labelNote(outlet(1, { alias: ' Godzilla Display Case ' }))).toBe('Godzilla Display Case')
  })

  it('reads a name that only starts like a spare’s as a name', () => {
    // Someone named these: "Plug 3" and "Outlet 5-5" are a spare's whole label, not the start of one.
    expect(labelNote(outlet(1, { alias: 'Outlet lamp' }))).toBe('Outlet lamp')
    expect(labelNote(outlet(1, { alias: 'Plug sign' }))).toBe('Plug sign')
  })
})

describe('a rename that came to nothing', () => {
  it('says why, and what to do', () => {
    expect(whyNotRenamed(new ApiError(401, 'unauthenticated', 'sign in'))).toBe('Not renamed: your session ended. Sign in again, then rename it.')
    expect(whyNotRenamed(new ApiError(403, 'forbidden', 'no'))).toBe('Not renamed: your account can’t rename strips.')
    expect(whyNotRenamed(new ApiError(404, 'unknown_strip', 'no strip with device id X'))).toBe('Not renamed: juice answered “no strip with device id X”.')
    expect(whyNotRenamed(new TypeError('fetch failed'))).toBe('Not renamed: can’t reach juice. Check the connection, then try again.')
    expect(whyNotRenamed(new DOMException('slow', 'TimeoutError'))).toBe('juice didn’t answer in time. Look at the name, and rename it again if it hasn’t changed.')
    expect(whyNotRenamed(new Error('?'))).toBe('Not renamed: something went wrong. Try again, and report it if it keeps happening.')
  })
})

describe('a strip’s own page', () => {
  it('says how long juice hasn’t been able to reach it', () => {
    const now = Date.parse('2026-12-04T14:32:00+00:00')
    const dead = strip('A', 'A', [], { status: 'unreachable', since: '2026-12-04T14:02:00+00:00' })
    expect(stripStatusText(dead, now)).toBe('Can’t reach it for 30 min')
    expect(stripStatusText(strip('A', 'A', []), now)).toBe('Reachable')
  })

  it('says what it draws, or nothing when juice can’t reach it', () => {
    expect(stripDrawText(strip('A', 'A', [], { draw_watts: 612.4 }))).toBe('612 W')
    expect(stripDrawText(strip('A', 'A', [], { draw_watts: 612.4, unmeasured_outlets: 2 }))).toBe('612 W, 2 outlets not measured')
    expect(stripDrawText(strip('A', 'A', [], { draw_watts: null }))).toBe('Not measured')
    expect(stripDrawText(strip('A', 'A', [], { status: 'unreachable', draw_watts: null }))).toBe('—')
  })
})

describe('an outlet’s row', () => {
  it('says what an outlet with no game has on it, if its label says', () => {
    expect(openOutletText(outlet(1, { alias: 'West Neon' }))).toBe('“West Neon”')
    expect(openOutletText(outlet(1, { alias: 'Unused' }))).toBe('No game')
  })

  it('says what it draws, not measured as such, and nothing it can’t read now', () => {
    expect(outletDrawText('powered', 131.4)).toBe('131 W')
    expect(outletDrawText('powered', null)).toBe('Not measured')
    expect(outletDrawText('unreachable', null)).toBe('')
  })
})

describe('where a game is plugged in, on the map', () => {
  it('names the strip and the outlet, or the plug', () => {
    const art = strip('A', 'Art row', [withGame(3, 'M0001', 'Blackout')])
    expect(whereOnStrip(art, 3)).toBe('Art row, outlet 3')
    const duck = strip('P', 'Duck Locker - M0037', [withGame(0, 'M0037', 'Duck Locker', { outlet: null })])
    expect(whereOnStrip(duck, null)).toBe('a plug of its own')
  })
})
