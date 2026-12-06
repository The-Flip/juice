import { describe, expect, it } from 'vitest'
import type { FloorMap, LabelWrite, LabelWritePlan, Outlet, Relabel, Strip } from '@/api/schema'
import { ApiError } from '@/api/client'
import {
  changeAbout,
  nameToStartFrom,
  changeWords,
  changeWarnings,
  gamesToPut,
  labelActions,
  laterRelabel,
  mapLineText,
  nothingMoreToSay,
  openOutletsByStrip,
  outletWhere,
  relabelHeadline,
  relabelRefusalText,
  writePhaseText,
  type Change,
  type HeardRelabel,
} from './relabels'

function outlet(plugId: number, n: number | null, fields: Partial<Outlet> = {}): Outlet {
  return {
    plug_id: plugId,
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

function withGame(plugId: number, n: number, assetId: string, name: string, fields: Partial<Outlet> = {}): Outlet {
  return outlet(plugId, n, { alias: `${name} - ${assetId}`, machine: { asset_id: assetId, name }, status: 'powered', relay: 'on', draw_watts: 120, ...fields })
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
    draw_watts: 0,
    unmeasured_outlets: 0,
    outlets: outlets.map((each) => ({ ...each, device_id: deviceId })),
    ...fields,
  }
}

// Row 1 stands at the top of the map, Row 2 under it; Row 3 is on no part of it.
const ROW_1 = strip('A', 'Row 1', [withGame(1, 1, 'M0001', 'Comet'), outlet(2, 2), outlet(3, 3, { alias: 'West Neon', relay: 'on', status: 'powered', draw_watts: 38 })])
const ROW_2 = strip('B', 'Row 2', [withGame(4, 1, 'M0002', 'Cyclone'), outlet(5, 2)])
const ROW_3 = strip('C', 'Row 3', [outlet(6, 1)], { status: 'unreachable', since: '2026-12-06T00:00:00Z' })
const PLUG = strip('P', 'Duck Locker', [withGame(7, 0, 'M0009', 'Duck Locker', { outlet: null })])
const STRIPS = [ROW_3, ROW_2, ROW_1, PLUG]

const MAP: FloorMap = {
  columns: 4,
  rows: 4,
  version: 'v1',
  places: [
    { asset_id: 'M0001', column: 1, row: 1, name: 'Comet', short_name: null },
    { asset_id: 'M0002', column: 1, row: 2, name: 'Cyclone', short_name: null },
    { asset_id: 'M0101', column: 2, row: 2, name: 'The Sports Zone', short_name: null },
  ],
  unplaced: [
    { asset_id: 'M0009', name: 'Duck Locker (Claw Machine)', short_name: 'Duck Locker' },
    { asset_id: 'M0102', name: 'Fireball (EM)', short_name: 'Fireball' },
  ],
}

function write(plugId: number, before: string, after: string, action: LabelWrite['action'], phase: LabelWrite['phase'], error: string | null = null): LabelWrite {
  return { plug_id: plugId, device_id: 'A', outlet: 1, before, after, action, phase, error }
}

function relabel(fields: Partial<Relabel> = {}): Relabel {
  return {
    relabel_id: 'r1',
    kind: 'put',
    state: 'running',
    asset_id: 'M0001',
    name: 'Comet',
    plug_id: 5,
    shortened: false,
    started_at: '2026-12-06T10:00:00Z',
    started_by: 'dana@example.org',
    writes: [write(1, 'Comet - M0001', 'Unused', 'unassign', 'pending'), write(5, 'Unused', 'Comet - M0001', 'assign', 'waiting')],
    ...fields,
  }
}

describe('outletWhere', () => {
  it('says the strip and the outlet', () => {
    expect(outletWhere(STRIPS, 5)).toBe('Row 2, outlet 2')
  })
  it('says a plug of its own by what it is called', () => {
    expect(outletWhere(STRIPS, 7)).toBe('Duck Locker, a plug of its own')
  })
  it('says no number for an outlet no strip has: its plug id is no outlet’s place', () => {
    expect(outletWhere(STRIPS, 42)).toBe('an outlet juice doesn’t list')
  })
})

describe('openOutletsByStrip', () => {
  it('lists the open outlets juice can reach, strip by strip from the top of the map', () => {
    const found = openOutletsByStrip(STRIPS, MAP.places)
    expect(found.map((each) => each.strip.name)).toEqual(['Row 1', 'Row 2'])
    expect(found[0]!.outlets.map((each) => each.plug_id)).toEqual([2, 3])
  })
  it('leaves out a strip with no open outlet', () => {
    expect(openOutletsByStrip([PLUG], MAP.places)).toEqual([])
  })
})

describe('gamesToPut', () => {
  it('splits every FlipFix game into those on no outlet and those on one, by name', () => {
    const { onNoOutlet, onAnOutlet } = gamesToPut(MAP, STRIPS, '')
    expect(onNoOutlet.map((each) => each.name)).toEqual(['Fireball (EM)', 'The Sports Zone'])
    expect(onAnOutlet).toEqual([
      { asset_id: 'M0001', name: 'Comet', on: 'Row 1, outlet 1' },
      { asset_id: 'M0002', name: 'Cyclone', on: 'Row 2, outlet 1' },
      { asset_id: 'M0009', name: 'Duck Locker (Claw Machine)', on: 'Duck Locker, a plug of its own' },
    ])
  })
  it('finds by name or tag, as Games does', () => {
    expect(gamesToPut(MAP, STRIPS, 'sports').onNoOutlet.map((each) => each.asset_id)).toEqual(['M0101'])
    expect(gamesToPut(MAP, STRIPS, 'm2').onAnOutlet.map((each) => each.asset_id)).toEqual(['M0002'])
  })
  it('names a game juice has no FlipFix name for by its tag', () => {
    const early: FloorMap = { ...MAP, places: [{ asset_id: 'M0103', column: 1, row: 1, name: null, short_name: null }], unplaced: [] }
    expect(gamesToPut(early, [], '').onNoOutlet).toEqual([{ asset_id: 'M0103', name: 'M0103', on: null }])
  })
})

describe('changeWords', () => {
  const plan = (writes: LabelWritePlan[]) => writes
  const unassign: LabelWritePlan = { plug_id: 1, device_id: 'A', outlet: 1, before: 'Comet - M0001', after: 'Unused', action: 'unassign' }
  const assign: LabelWritePlan = { plug_id: 5, device_id: 'B', outlet: 2, before: 'Unused', after: 'Comet - M0001', action: 'assign' }
  it('is a move when it clears another outlet first', () => {
    const change: Change = { kind: 'put', plugId: 5, assetId: 'M0001', name: 'Comet' }
    expect(changeWords(change, plan([unassign, assign]), STRIPS)).toEqual({
      title: 'Move Comet to Row 2, outlet 2?',
      confirm: 'Move',
      cable: 'Plug it into the new outlet as well: juice follows the label, not the cable.',
    })
  })
  it('is a put for a game on no outlet', () => {
    const change: Change = { kind: 'put', plugId: 5, assetId: 'M0101', name: 'The Sports Zone' }
    expect(changeWords(change, plan([assign]), STRIPS).title).toBe('Put The Sports Zone on Row 2, outlet 2?')
    expect(changeWords(change, plan([assign]), STRIPS).confirm).toBe('Put it here')
  })
  it('takes a game off the floor', () => {
    const change: Change = { kind: 'free', plugId: 1, assetId: 'M0001', name: 'Comet' }
    expect(changeWords(change, plan([unassign]), STRIPS)).toEqual({
      title: 'Take Comet off the floor?',
      confirm: 'Take off the floor',
      cable: 'Unplug it when you move it.',
    })
  })
})

describe('changeWarnings', () => {
  const unassign: LabelWritePlan = { plug_id: 1, device_id: 'A', outlet: 1, before: 'Comet - M0001', after: 'Unused', action: 'unassign' }
  const onto = (plugId: number, before: string): LabelWritePlan => ({ plug_id: plugId, device_id: 'A', outlet: 2, before, after: 'Comet - M0001', action: 'assign' })
  const put: Change = { kind: 'put', plugId: 2, assetId: 'M0001', name: 'Comet' }

  it('says to turn a game off before it is unplugged', () => {
    expect(changeWarnings(put, { writes: [unassign, onto(2, 'Unused')], shortened: false }, STRIPS, 'on')).toEqual([
      'Comet is on. Turn it off before you unplug it.',
    ])
  })
  it('says nothing of the relay of a game that stays plugged in where it is, or is off', () => {
    expect(changeWarnings(put, { writes: [onto(2, 'Unused')], shortened: false }, STRIPS, 'on')).toEqual([])
    expect(changeWarnings(put, { writes: [unassign, onto(2, 'Unused')], shortened: false }, STRIPS, 'off')).toEqual([])
  })
  it('says a label that means something is replaced, and what is drawing there', () => {
    const toNeon: Change = { ...put, plugId: 3 }
    expect(changeWarnings(toNeon, { writes: [onto(3, 'West Neon')], shortened: false }, STRIPS, null)).toEqual([
      'This outlet is labelled “West Neon”. That label is replaced, and something on it is drawing 38 W.',
    ])
  })
  it('says the name was shortened', () => {
    expect(changeWarnings(put, { writes: [onto(2, 'Unused')], shortened: true }, STRIPS, null)).toEqual([
      'The name is shortened to fit the Kasa label. The asset tag in it is what counts.',
    ])
  })
})

describe('labelActions', () => {
  const operator = { kind: 'signed_in', name: 'Dana', actor: 'dana@example.org', canControlPower: true } as const
  it('offers the buttons to someone who can switch power', () => {
    expect(labelActions(operator, ROW_1)).toEqual({ kind: 'buttons', blocked: null })
  })
  it('says why not on a strip juice can’t reach', () => {
    expect(labelActions(operator, ROW_3)).toEqual({ kind: 'buttons', blocked: 'juice can’t reach this strip, so its labels can’t be changed now.' })
  })
  it('says an account that can’t switch power can’t change outlets either', () => {
    expect(labelActions({ ...operator, canControlPower: false }, ROW_1)).toEqual({ kind: 'not_allowed' })
  })
  it('shows nothing to anyone not signed in', () => {
    expect(labelActions({ kind: 'visitor' }, ROW_1)).toEqual({ kind: 'hidden' })
    expect(labelActions({ kind: 'ended' }, ROW_1)).toEqual({ kind: 'hidden' })
  })
})

describe('laterRelabel', () => {
  it('takes word of another change', () => {
    const word = relabel({ relabel_id: 'r2' })
    expect(laterRelabel({ heard: 'live', relabel: relabel() }, word)).toBe(word)
    expect(laterRelabel(null, word)).toBe(word)
  })
  it('never lets older word of the same change undo newer', () => {
    const later = relabel({ writes: [write(1, 'a', 'Unused', 'unassign', 'done'), write(5, 'Unused', 'b', 'assign', 'pending')] })
    expect(laterRelabel({ heard: 'live', relabel: later }, relabel())).toBeNull()
    expect(laterRelabel({ heard: 'live', relabel: relabel() }, later)).toBe(later)
  })
  it('keeps how it ended over word of it running', () => {
    const ended = relabel({ state: 'done' })
    expect(laterRelabel({ heard: 'live', relabel: ended }, relabel())).toBeNull()
    expect(laterRelabel({ heard: 'live', relabel: relabel() }, ended)).toBe(ended)
  })
  it('never takes late word of a change older than the one held', () => {
    // A 202 for r1 that arrives after r2 has started: r1 has ended unheard.
    const newer = relabel({ relabel_id: 'r2', started_at: '2026-12-06T10:05:00Z' })
    expect(laterRelabel({ heard: 'live', relabel: newer }, relabel())).toBeNull()
  })
  it('takes how it ended over having lost track of it', () => {
    const ended = relabel({ state: 'done' })
    expect(laterRelabel({ heard: 'lost', relabel: relabel() }, ended)).toBe(ended)
  })
})

describe('relabelHeadline', () => {
  const me = 'dana@example.org'
  const moved = (fields: Partial<Relabel>) => ({ heard: 'live' as const, relabel: relabel(fields) })
  it('says a move going on, and whose it is when it isn’t yours', () => {
    expect(relabelHeadline(moved({}), me, STRIPS)).toEqual({ text: 'Moving Comet to Row 2, outlet 2…', tone: 'progress' })
    expect(relabelHeadline(moved({}), 'sam@example.org', STRIPS).text).toBe('Dana is moving Comet to Row 2, outlet 2…')
  })
  it('says how each kind ended', () => {
    expect(relabelHeadline(moved({ state: 'done' }), me, STRIPS)).toEqual({ text: 'Moved Comet to Row 2, outlet 2.', tone: 'done' })
    const put = { writes: [write(5, 'Unused', 'Comet - M0001', 'assign', 'done')] }
    expect(relabelHeadline(moved({ ...put, state: 'done' }), me, STRIPS).text).toBe('Put Comet on Row 2, outlet 2.')
    expect(relabelHeadline(moved({ ...put }), me, STRIPS).text).toBe('Putting Comet on Row 2, outlet 2…')
    const free = { kind: 'free' as const, plug_id: 1, writes: [write(1, 'Comet - M0001', 'Unused', 'unassign', 'done')] }
    expect(relabelHeadline(moved({ ...free, state: 'done' }), me, STRIPS).text).toBe('Took Comet off the floor.')
    expect(relabelHeadline(moved(free), 'sam@example.org', STRIPS).text).toBe('Dana is taking Comet off the floor…')
  })
  it('says a move that failed after clearing the old outlet may have left the game on none, and where to look', () => {
    const half = moved({
      state: 'failed',
      writes: [write(1, 'Comet - M0001', 'Unused', 'unassign', 'done'), write(5, 'Unused', 'Comet - M0001', 'assign', 'failed', 'strip did not answer')],
    })
    expect(relabelHeadline(half, me, STRIPS)).toEqual({
      // The new outlet may have taken its label even so: juice couldn't record it.
      text: 'Couldn’t move Comet. Its old outlet is cleared: if Row 2, outlet 2’s label isn’t Comet’s, put it on an outlet again.',
      tone: 'problem',
    })
  })
  it('asks to look at the outlet when the first write failed', () => {
    const none = moved({
      state: 'failed',
      writes: [write(1, 'Comet - M0001', 'Unused', 'unassign', 'failed', 'no'), write(5, 'Unused', 'Comet - M0001', 'assign', 'not_sent')],
    })
    // The strip may have taken the label even so (juice couldn't record it): the write says which.
    expect(relabelHeadline(none, me, STRIPS).text).toBe('Couldn’t move Comet. Look at the outlet to see where it stands.')
  })
  it('says it lost track, and where to look', () => {
    expect(relabelHeadline({ heard: 'lost', relabel: relabel() }, me, STRIPS)).toEqual({
      text: 'Lost track of moving Comet. Look at the outlets to see where it is.',
      tone: 'problem',
    })
  })
})

describe('writePhaseText', () => {
  it('says each phase', () => {
    expect(writePhaseText(write(1, 'a', 'b', 'assign', 'waiting'))).toBe('Waiting')
    expect(writePhaseText(write(1, 'a', 'b', 'assign', 'pending'))).toBe('Writing…')
    expect(writePhaseText(write(1, 'a', 'b', 'assign', 'done'))).toBe('Done')
    expect(writePhaseText(write(1, 'a', 'b', 'assign', 'failed', 'strip did not answer'))).toBe('Failed: strip did not answer')
    expect(writePhaseText(write(1, 'a', 'b', 'assign', 'not_sent'))).toBe('Not sent')
  })
})

describe('relabelRefusalText', () => {
  it('names who is already changing an outlet', () => {
    const error = new ApiError(409, 'relabel_in_flight', 'another change is running', { relabel: relabel() })
    expect(relabelRefusalText(error, 'sending', STRIPS)).toBe('Dana is already moving Comet. Try again when that’s done.')
  })
  it('says where someone else is putting a game', () => {
    const put = relabel({ writes: [write(5, 'Unused', 'Comet - M0001', 'assign', 'pending')] })
    const error = new ApiError(409, 'relabel_in_flight', 'another change is running', { relabel: put })
    expect(relabelRefusalText(error, 'sending', STRIPS)).toBe('Dana is already putting Comet on Row 2, outlet 2. Try again when that’s done.')
  })
  it('says the outlet changed while someone was looking', () => {
    const other = new ApiError(409, 'outlet_changed', 'changed', { machine: { asset_id: 'M0002', name: 'Cyclone' } })
    expect(relabelRefusalText(other, 'sending', STRIPS)).toBe('The outlet changed while you were looking: Cyclone is on it now.')
    expect(relabelRefusalText(new ApiError(409, 'outlet_changed', 'changed'), 'sending', STRIPS)).toBe(
      'The outlet changed while you were looking: it has no game now.',
    )
  })
  it('says which game is on the outlet now', () => {
    const error = new ApiError(409, 'outlet_taken', 'taken', { machine: { asset_id: 'M0002', name: 'Cyclone' } })
    expect(relabelRefusalText(error, 'sending', STRIPS)).toBe('Cyclone is on this outlet now. Take it off first.')
  })
  it('passes on juice’s own reason', () => {
    const error = new ApiError(409, 'not_controllable', 'Row 3 can’t be reached')
    expect(relabelRefusalText(error, 'checking', STRIPS)).toBe('juice refused: Row 3 can’t be reached')
  })
  it('says a session that ended, and an account that may not', () => {
    expect(relabelRefusalText(new ApiError(401, 'unauthenticated', 'x'), 'sending', STRIPS)).toBe('Your session ended. Sign in again to change outlets.')
    expect(relabelRefusalText(new ApiError(403, 'forbidden', 'x'), 'sending', STRIPS)).toBe('Your account can’t change outlets.')
  })
  it('says a change sent with no answer may have started', () => {
    expect(relabelRefusalText(new DOMException('t', 'TimeoutError'), 'sending', STRIPS)).toBe(
      'No answer from juice, so it may have started. Look at the outlets before trying again.',
    )
    expect(relabelRefusalText(new TypeError('x'), 'checking', STRIPS)).toBe('Can’t reach juice. Check the connection, then try again.')
  })
})

describe('nothingMoreToSay', () => {
  const ended = { heard: 'live' as const, relabel: relabel({ state: 'done' }) }
  it('is so once a change has ended and its floor map step, if any, went as asked', () => {
    expect(nothingMoreToSay(ended, null)).toBe(true)
    expect(nothingMoreToSay(ended, { kind: 'saved' })).toBe(true)
    expect(nothingMoreToSay(ended, { kind: 'not_on_it' })).toBe(true)
  })
  it('is not while it runs, or while the floor map step is going or went wrong', () => {
    expect(nothingMoreToSay({ heard: 'live', relabel: relabel() }, null)).toBe(false)
    expect(nothingMoreToSay(ended, { kind: 'saving' })).toBe(false)
    expect(nothingMoreToSay(ended, { kind: 'failed', why: 'x' })).toBe(false)
    expect(nothingMoreToSay(ended, { kind: 'lost' })).toBe(false)
  })
})

describe('mapLineText', () => {
  it('says how taking it off the floor map went', () => {
    expect(mapLineText({ kind: 'saving' })).toBe('Taking it off the floor map…')
    expect(mapLineText({ kind: 'saved' })).toBe('Taken off the floor map.')
    expect(mapLineText({ kind: 'not_on_it' })).toBe('It wasn’t on the floor map.')
    expect(mapLineText({ kind: 'not_tried' })).toBe('Left on the floor map, since its outlet wasn’t freed.')
    expect(mapLineText({ kind: 'lost' })).toBe(
      'Still on the floor map: juice lost track of the change. If its outlet is free, take it off in Edit floor map.',
    )
    expect(mapLineText({ kind: 'failed', why: 'Can’t reach juice.' })).toBe(
      'Its outlet is free, but it is still on the floor map: Can’t reach juice. Take it off in Edit floor map.',
    )
  })
})

describe('changeAbout', () => {
  it('is the game, leading to its page; a naming, the outlet', () => {
    expect(changeAbout({ kind: 'free', plugId: 1, assetId: 'M0001', name: 'Comet' }, STRIPS)).toEqual({ title: 'Comet', assetId: 'M0001' })
    expect(changeAbout({ kind: 'label', plugId: 5, label: 'East Neon' }, STRIPS)).toEqual({ title: 'Row 2, outlet 2', assetId: null })
  })
})

describe('nameToStartFrom', () => {
  it('is what the label says, when it says something a name can be', () => {
    expect(nameToStartFrom(outlet(2, 2, { alias: 'West Neon' }))).toBe('West Neon')
  })
  it('is empty on a spare, and on a label with an asset id in it, which no name may have', () => {
    expect(nameToStartFrom(outlet(2, 2, { alias: 'Unused' }))).toBe('')
    expect(nameToStartFrom(outlet(2, 2, { alias: 'Old - M0999' }))).toBe('')
  })
})

describe('naming an outlet with no game', () => {
  const naming: Change = { kind: 'label', plugId: 5, label: 'East Neon' }
  const named = (after: string): LabelWritePlan => ({ plug_id: 5, device_id: 'B', outlet: 2, before: 'Unused', after, action: 'label' })
  const change = (fields: Partial<Relabel>): HeardRelabel => ({
    heard: 'live',
    relabel: relabel({ kind: 'label', asset_id: null, name: null, plug_id: 5, writes: [write(5, 'Unused', 'East Neon', 'label', 'pending')], ...fields }),
  })

  it('asks before naming it, and before marking it unused', () => {
    expect(changeWords(naming, [named('East Neon')], STRIPS)).toEqual({ title: 'Name Row 2, outlet 2 “East Neon”?', confirm: 'Name it', cable: null })
    expect(changeWords({ ...naming, label: '' }, [named('Unused')], STRIPS)).toEqual({
      title: 'Mark Row 2, outlet 2 unused?',
      confirm: 'Mark unused',
      cable: null,
    })
  })

  it('has nothing to warn of: no game is unplugged, and the label it replaces is in the question', () => {
    expect(changeWarnings(naming, { writes: [named('East Neon')], shortened: false }, STRIPS, null)).toEqual([])
    expect(changeWarnings({ ...naming, label: '' }, { writes: [named('Unused')], shortened: false }, STRIPS, null)).toEqual([])
  })

  it('warns when a name reads as a spare’s label, so the outlet would show no name', () => {
    expect(changeWarnings(naming, { writes: [named('Unused bench light')], shortened: false }, STRIPS, null)).toEqual([
      '“Unused bench light” reads as a spare outlet’s label, so the outlet will show no name. Leave “unused” out to show it.',
    ])
    expect(changeWarnings(naming, { writes: [named('Outlet 3')], shortened: false }, STRIPS, null)).toEqual([
      '“Outlet 3” reads as a spare outlet’s label, so the outlet will show no name. Say what is plugged in, such as “Outlet 3 sign”.',
    ])
  })

  it('says how it is going, and how it ended', () => {
    expect(relabelHeadline(change({}), 'dana@example.org', STRIPS).text).toBe('Naming Row 2, outlet 2…')
    expect(relabelHeadline(change({}), 'sam@example.org', STRIPS).text).toBe('Dana is naming Row 2, outlet 2…')
    expect(relabelHeadline(change({ state: 'done' }), 'dana@example.org', STRIPS).text).toBe('Named Row 2, outlet 2 “East Neon”.')
    const unused = { state: 'done' as const, writes: [write(5, 'West Neon', 'Unused', 'label', 'done')] }
    expect(relabelHeadline(change(unused), 'dana@example.org', STRIPS).text).toBe('Marked Row 2, outlet 2 unused.')
    expect(relabelHeadline(change({ state: 'failed' }), 'dana@example.org', STRIPS).text).toBe(
      'Couldn’t name Row 2, outlet 2. Look at the outlet to see where it stands.',
    )
    expect(relabelHeadline({ ...change({}), heard: 'lost' }, 'dana@example.org', STRIPS).text).toBe(
      'Lost track of naming Row 2, outlet 2. Look at the outlets to see where it is.',
    )
  })

  it('names who is naming an outlet when another change is refused', () => {
    const error = new ApiError(409, 'relabel_in_flight', 'busy', { relabel: change({}).relabel })
    expect(relabelRefusalText(error, 'sending', STRIPS)).toBe('Dana is already naming Row 2, outlet 2. Try again when that’s done.')
  })
})
