import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, LabelWrite, Outlet, Relabel, StreamFrame, Strip } from '@/api/schema'
import { useFloor } from '@/floor/store'
import { controlledStream, json, renderAt } from '@/test-render'

// From the floor map to the outlets (docs/app-v2/outlet_assignment.md, step 9):
// Plug in, the editor's Review and save with the outlets, and Outlets' loose ends.

const viewer = { audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@example.org' }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

function outlet(deviceId: string, plugId: number, n: number, fields: Partial<Outlet> = {}): Outlet {
  return { plug_id: plugId, alias: 'Unused', status: 'off', relay: 'off', draw_watts: 0, status_since: null, has_emeter: true, machine: null, device_id: deviceId, outlet: n, ...fields }
}

function game(deviceId: string, plugId: number, n: number, assetId: string, name: string): Outlet {
  return outlet(deviceId, plugId, n, { alias: `${name} - ${assetId}`, machine: { asset_id: assetId, name }, status: 'off' })
}

function strip(deviceId: string, name: string, outlets: Outlet[]): Strip {
  return { device_id: deviceId, name, named: true, kasa_name: null, status: 'reachable', since: null, circuit_id: null, sort_order: null, draw_watts: 0, unmeasured_outlets: 0, outlets }
}

// A room 3 wide and 6 deep. Blackout (Art row) at the top, Comet (Far row)
// near the bottom, and The Sports Zone, on no outlet, at the very bottom.
const ART = strip('D1', 'Art row', [game('D1', 1, 1, 'M0013', 'Blackout'), outlet('D1', 2, 2)])
const FAR = strip('D3', 'Far row', [game('D3', 5, 1, 'M0001', 'Comet'), outlet('D3', 6, 2)])
const COIN = strip('D2', 'Coin-op', [outlet('D2', 7, 1)])
const MAP: FloorMap = {
  columns: 3,
  rows: 6,
  places: [
    { asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null },
    { asset_id: 'M0001', column: 2, row: 5, name: 'Comet', short_name: null },
    { asset_id: 'M0101', column: 2, row: 6, name: 'The Sports Zone', short_name: null },
  ],
  version: 'v1',
  unplaced: [{ asset_id: 'M0011', name: 'The Incredible Hulk', short_name: 'Hulk' }],
}

function write(plugId: number, before: string, after: string, action: LabelWrite['action'], phase: LabelWrite['phase']): LabelWrite {
  return { plug_id: plugId, device_id: 'D1', outlet: 1, before, after, action, phase, error: null }
}

function relabel(fields: Partial<Relabel>): Relabel {
  return {
    relabel_id: 'r1',
    kind: 'put',
    state: 'running',
    asset_id: 'M0101',
    name: 'The Sports Zone',
    plug_id: 6,
    shortened: false,
    started_at: '2026-12-06T10:00:00Z',
    started_by: 'dana@example.org',
    writes: [],
    ...fields,
  }
}

const hello: StreamFrame = { type: 'hello', seq: 1, epoch: 'e1', current_operation: null, current_relabel: null, infrastructure: [] }

type Answer = (url: string, init?: RequestInit) => Promise<Response> | null

/** /me as given, the strips (as `strips()` has them at each read), the map, a stream; `extra` first. */
function serve(me: object, { strips = () => [ART, FAR, COIN], map = () => MAP, extra = () => null }: { strips?: () => Strip[]; map?: () => FloorMap; extra?: Answer } = {}) {
  const stream = controlledStream()
  const server = vi.fn<typeof fetch>(async (input, init) => {
    const url = String(input)
    const answer = extra(url, init)
    if (answer) return answer
    if (url === '/api/v2/stream') return stream.response
    if (url === '/api/v2/infrastructure') return json({ infrastructure: [] })
    if (url === '/api/v2/me') return json(me)
    if (url === '/api/v2/strips') return json({ strips: strips() })
    if (url === '/api/v2/floor-map' && !init?.method) return json(map())
    if (url === '/api/v2/machines') return json({ machines: [] })
    throw new Error(`unexpected fetch: ${init?.method ?? 'GET'} ${url}`)
  })
  vi.stubGlobal('fetch', server)
  return { server, stream }
}

/** The elements are named these, in order, as a screen reader names them. */
function expectNames(elements: HTMLElement[], names: string[]) {
  expect(elements).toHaveLength(names.length)
  elements.forEach((element, i) => expect(element).toHaveAccessibleName(names[i]))
}

beforeEach(() => useFloor.getState().reset())
afterEach(() => {
  vi.unstubAllGlobals()
  sessionStorage.clear()
})

describe('Plug in', () => {
  it('lists the open outlets, the strip whose games stand nearest first, and puts the game on the one chosen', async () => {
    let plugged = false
    const sportsZone = game('D3', 6, 2, 'M0101', 'The Sports Zone')
    const { stream } = serve(operator, {
      strips: () => [ART, plugged ? { ...FAR, outlets: [FAR.outlets[0]!, sportsZone] } : FAR, COIN],
      extra: (url, init) => {
        if (url === '/api/v2/outlets/6/game/preview?asset_id=M0101') {
          return Promise.resolve(json({ writes: [{ plug_id: 6, device_id: 'D3', outlet: 2, before: 'Unused', after: 'The Sports Zone - M0101', action: 'assign' }], shortened: false }))
        }
        if (url === '/api/v2/outlets/6/game' && init?.method === 'PUT') {
          return Promise.resolve(json({ relabel: relabel({ writes: [write(6, 'Unused', 'The Sports Zone - M0101', 'assign', 'pending')] }) }, 202))
        }
        return null
      },
    })
    renderAt('/outlets/plug-in/M0101')
    act(() => stream.send(hello))
    expect(await screen.findByRole('heading', { name: 'Plug in The Sports Zone' })).toBeInTheDocument()
    expect(screen.getByText('Strips whose games stand nearest it come first.')).toBeInTheDocument()
    const groups = within(screen.getByRole('region', { name: 'Open outlets' })).getAllByRole('group')
    expectNames(groups, ['Far row · near Comet', 'Art row · near Blackout', 'Coin-op'])

    await userEvent.click(within(groups[0]!).getByRole('button', { name: /^Outlet 2/ }))
    const sheet = within(await screen.findByRole('dialog'))
    expect(await sheet.findByRole('heading', { name: 'Put The Sports Zone on Far row, outlet 2?' })).toBeInTheDocument()
    await userEvent.click(await sheet.findByRole('button', { name: 'Put it here' }))
    plugged = true
    act(() => stream.send({ type: 'relabel', seq: 2, relabel: relabel({ state: 'done', writes: [write(6, 'Unused', 'The Sports Zone - M0101', 'assign', 'done')] }) }))
    expect(await sheet.findByText('Put The Sports Zone on Far row, outlet 2.')).toBeInTheDocument()
    act(() => stream.send({ type: 'assignments', seq: 3 }))

    await userEvent.keyboard('{Escape}')
    // The strips are read again once a change ends: the game is on its outlet now.
    expect(await screen.findByRole('link', { name: 'Far row, outlet 2' })).toHaveAttribute('href', '/outlets/D3')
    expect(screen.queryByRole('region', { name: 'Open outlets' })).toBeNull()
  })

  it('lists the strips in floor order for a game not on the map', async () => {
    serve(operator)
    renderAt('/outlets/plug-in/M0011')
    expect(await screen.findByText('It isn’t on the floor map, so the strips are in floor order.')).toBeInTheDocument()
    const groups = within(screen.getByRole('region', { name: 'Open outlets' })).getAllByRole('group')
    expectNames(groups, ['Art row', 'Far row', 'Coin-op'])
  })

  it('says where a game is that is on an outlet already, and lists nothing', async () => {
    serve(operator)
    renderAt('/outlets/plug-in/M0013')
    expect(await screen.findByRole('link', { name: 'Art row, outlet 1' })).toBeInTheDocument()
    expect(screen.getByText(/^Blackout is on/)).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Open outlets' })).toBeNull()
  })

  it('says FlipFix has no such game', async () => {
    serve(operator)
    renderAt('/outlets/plug-in/M9999')
    expect(await screen.findByRole('heading', { name: 'No such game' })).toBeInTheDocument()
    expect(screen.getByText('FlipFix has no game M9999.')).toBeInTheDocument()
  })

  it('tells someone without power control that they can’t change outlets', async () => {
    serve(viewer)
    renderAt('/outlets/plug-in/M0101')
    expect(await screen.findByText('Your account can’t change outlets.')).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Open outlets' })).toBeNull()
  })
})

function editor() {
  return screen.getByRole('list', { name: 'Floor map editor' })
}

async function review() {
  await userEvent.click(screen.getByRole('button', { name: 'Review' }))
  return within(await screen.findByRole('dialog', { name: /^Save \d+ changes?\?$/ }))
}

async function savedSheet() {
  return within(await screen.findByRole('dialog', { name: 'Saved' }))
}

/** The map with these games taken off it. */
function without(...assetIds: string[]): FloorMap {
  return { ...MAP, version: 'v2', places: MAP.places.filter((place) => !assetIds.includes(place.asset_id)) }
}

async function takeOffTheMap(name: RegExp) {
  await userEvent.click(within(editor()).getByRole('button', { name }))
  await userEvent.click(screen.getByRole('button', { name: 'Take off map' }))
}

async function replaceWith(old: RegExp, title: string, chosen: RegExp) {
  await userEvent.click(within(editor()).getByRole('button', { name: old }))
  await userEvent.click(screen.getByRole('button', { name: 'Replace…' }))
  const picker = within(await screen.findByRole('dialog', { name: title }))
  await userEvent.click(picker.getByRole('button', { name: chosen }))
}

async function putAt(spot: string, chosen: RegExp) {
  await userEvent.click(within(editor()).getByRole('button', { name: `Empty spot ${spot}` }))
  const picker = within(await screen.findByRole('dialog', { name: `Put a game at ${spot}` }))
  await userEvent.click(picker.getByRole('button', { name: chosen }))
}

/** A change accepted, and running until the stream says otherwise. */
function started(fields: Partial<Relabel>) {
  return Promise.resolve(json({ relabel: relabel(fields) }, 202))
}

function ended(stream: ReturnType<typeof serve>['stream'], seq: number, fields: Partial<Relabel>) {
  act(() => stream.send({ type: 'relabel', seq, relabel: relabel({ ...fields, state: 'done' }) }))
}

const HULK_ON_BLACKOUTS = { relabel_id: 'r1', kind: 'put' as const, asset_id: 'M0011', name: 'The Incredible Hulk', plug_id: 1 }
const BLACKOUT_FREED = { relabel_id: 'r2', kind: 'free' as const, asset_id: 'M0013', name: 'Blackout', plug_id: 1 }

describe('the floor map editor: replacing a game', () => {
  it('puts the new game where the old one stood, and Review gives it the old one’s outlet, in one change Save shows', async () => {
    const sent: string[] = []
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json({ ...MAP, version: 'v2' }))
        if (url === '/api/v2/outlets/1/game' && init?.method === 'PUT') {
          sent.push(String(init.body))
          return started(HULK_ON_BLACKOUTS)
        }
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('The Incredible Hulk replaces Blackout at A1.')

    const sheet = await review()
    const hulk = sheet.getByRole('group', { name: 'The Incredible Hulk' })
    expect(within(hulk).getByRole('radio', { name: 'Blackout’s outlet, Art row, outlet 1' })).toBeChecked()
    expect(within(hulk).getByRole('radio', { name: 'No change: not plugged in' })).not.toBeChecked()
    expect(sheet.getByText(/goes to The Incredible Hulk\.$/)).toHaveTextContent('Blackout’s outlet (Art row, outlet 1) goes to The Incredible Hulk.')
    expect(sheet.queryByRole('checkbox', { name: /Blackout/ })).toBeNull()
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(await saved.findByText('Changing the outlet…')).toBeInTheDocument()
    expect(saved.getByRole('list', { name: 'Outlet changes' })).toHaveTextContent('Art row, outlet 1: Blackout → The Incredible HulkChanging…')
    // The map first; then the label straight from Blackout's to the Hulk's, bound to Blackout.
    expect(sent).toEqual(['PUT /api/v2/floor-map', 'PUT /api/v2/outlets/1/game', '{"asset_id":"M0011","replacing":"M0013"}'])
    // Nothing closes it while the outlet changes.
    expect(saved.queryByRole('button', { name: 'Close' })).toBeNull()
    expect(saved.getByRole('button', { name: 'Done' })).toBeDisabled()
    await userEvent.keyboard('{Escape}')
    expect(screen.getByRole('dialog', { name: 'Saved' })).toBeInTheDocument()

    ended(stream, 2, HULK_ON_BLACKOUTS)
    expect(await saved.findByText('Outlet changed.')).toBeInTheDocument()
    // Said here as it went: the strip pages don't say it again.
    expect(useFloor.getState().relabel).toBeNull()
    await userEvent.click(saved.getByRole('button', { name: 'Done' }))
    expect(screen.queryByRole('dialog', { name: 'Saved' })).toBeNull()
  })

  it('frees the old outlet when the new game isn’t put on it, and puts it on another chosen in the sheet', async () => {
    const sent: string[] = []
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json({ ...MAP, version: 'v2' }))
        if (url === '/api/v2/outlets/6/game' && init?.method === 'PUT') return started({ ...HULK_ON_BLACKOUTS, plug_id: 6 })
        if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') return started(BLACKOUT_FREED)
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    const sheet = await review()
    await userEvent.click(sheet.getByRole('radio', { name: 'No change: not plugged in' }))
    expect(sheet.getByRole('checkbox', { name: 'Free Blackout’s outlet (Art row, outlet 1)' })).toBeChecked()

    await userEvent.click(sheet.getByRole('button', { name: 'Another outlet for The Incredible Hulk' }))
    const list = within(sheet.getByRole('region', { name: 'An outlet for The Incredible Hulk' }))
    const groups = list.getAllByRole('group')
    // Blackout is off the map in the draft: Comet's strip is the nearest.
    expectNames(groups, ['Far row · near Comet', 'Art row', 'Coin-op'])
    await userEvent.click(within(groups[0]!).getByRole('button', { name: /^Outlet 2/ }))
    expect(sheet.getByRole('radio', { name: 'Far row, outlet 2' })).toBeChecked()
    expect(sheet.getByRole('radio', { name: 'No change: not plugged in' })).not.toBeChecked()
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(await saved.findByText('Changing outlet 1 of 2…')).toBeInTheDocument()
    ended(stream, 2, { ...HULK_ON_BLACKOUTS, plug_id: 6 })
    expect(await saved.findByText('Changing outlet 2 of 2…')).toBeInTheDocument()
    ended(stream, 3, BLACKOUT_FREED)
    expect(await saved.findByText('Outlets changed.')).toBeInTheDocument()
    expect(sent).toEqual(['PUT /api/v2/floor-map', 'PUT /api/v2/outlets/6/game', 'DELETE /api/v2/outlets/1/game?asset_id=M0013'])
  })

  it('offers, but doesn’t choose, the old outlet for a game already on the map: it may only have been pushed there', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Sports Zone/)
    const zone = within((await review()).getByRole('group', { name: 'The Sports Zone' }))
    expect(zone.getByRole('radio', { name: 'No change: not plugged in' })).toBeChecked()
    expect(zone.getByRole('radio', { name: 'Blackout’s outlet, Art row, outlet 1' })).not.toBeChecked()
  })

  it('offers Plug in at the end for a game whose outlet change failed', async () => {
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json({ ...MAP, version: 'v2' }))
        if (url === '/api/v2/outlets/1/game' && init?.method === 'PUT') {
          return Promise.resolve(json({ error: { code: 'outlet_changed', message: 'Comet is on this outlet now, not M0013', detail: { machine: { asset_id: 'M0001', name: 'Comet' } } } }, 409))
        }
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    await userEvent.click((await review()).getByRole('button', { name: 'Save' }))
    const saved = await savedSheet()
    expect(await saved.findByText('Changed 0 of 1 outlet.')).toBeInTheDocument()
    expect(saved.getByRole('link', { name: 'Plug in The Incredible Hulk' })).toHaveAttribute('href', '/outlets/plug-in/M0011')
  })

  it('leaves out of a game’s list an outlet another game chose in this review', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putAt('C1', /Hulk/)
    await putAt('C2', /Sports Zone/)
    const sheet = await review()
    const hulk = within(sheet.getByRole('group', { name: 'The Incredible Hulk' }))
    await userEvent.click(hulk.getByRole('button', { name: 'Another outlet for The Incredible Hulk' }))
    await userEvent.click(within(sheet.getByRole('group', { name: /^Far row/ })).getByRole('button', { name: /^Outlet 2/ }))
    const zone = within(sheet.getByRole('group', { name: 'The Sports Zone' }))
    await userEvent.click(zone.getByRole('button', { name: 'Another outlet for The Sports Zone' }))
    const list = within(sheet.getByRole('region', { name: 'An outlet for The Sports Zone' }))
    expectNames(list.getAllByRole('group'), ['Art row · near Blackout', 'Coin-op'])
    await userEvent.click(list.getByRole('button', { name: 'Back to the review' }))
    // The review again, as it was: the list chose nothing.
    expect(within(sheet.getByRole('group', { name: 'The Sports Zone' })).getByRole('radio', { name: 'No change: not plugged in' })).toBeChecked()
    expect(within(sheet.getByRole('group', { name: 'The Incredible Hulk' })).getByRole('radio', { name: 'Far row, outlet 2' })).toBeChecked()
  })
})

describe('the floor map editor: Review’s outlets', () => {
  it('asks about a game moved that is on an outlet, and changes nothing unless told', async () => {
    const sent: string[] = []
    serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json({ ...MAP, version: 'v2' }))
        return null
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putAt('C1', /Comet/)
    const sheet = await review()
    const comet = within(sheet.getByRole('group', { name: 'Comet' }))
    expect(comet.getByRole('radio', { name: 'No change: stays on Far row, outlet 1' })).toBeChecked()
    expect(comet.getAllByRole('radio')).toHaveLength(1)
    expect(comet.getByRole('button', { name: 'Another outlet for Comet' })).toBeInTheDocument()
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(saved.getByText('Saved. 1 change on the map for everyone.')).toBeInTheDocument()
    expect(saved.queryByRole('list', { name: 'Outlet changes' })).toBeNull()
    expect(sent).toEqual(['PUT /api/v2/floor-map'])
  })

  it('leaves a new game unplugged unless told, and ends the save with Plug in for it', async () => {
    serve(operator, {
      extra: (url, init) => (url === '/api/v2/floor-map' && init?.method === 'PUT' ? Promise.resolve(json({ ...MAP, version: 'v2' })) : null),
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putAt('C1', /Hulk/)
    const sheet = await review()
    expect(within(sheet.getByRole('group', { name: 'The Incredible Hulk' })).getByRole('radio', { name: 'No change: not plugged in' })).toBeChecked()
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(saved.getByRole('link', { name: 'Plug in The Incredible Hulk' })).toHaveAttribute('href', '/outlets/plug-in/M0011')
  })

  it('frees the outlet of a game taken off the map, once the map is saved, unless unticked', async () => {
    const sent: string[] = []
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json(without('M0013', 'M0001')))
        if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') return started(BLACKOUT_FREED)
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    await takeOffTheMap(/Comet/)
    const sheet = await review()
    expect(sheet.getByRole('checkbox', { name: 'Free Blackout’s outlet (Art row, outlet 1)' })).toBeChecked()
    await userEvent.click(sheet.getByRole('checkbox', { name: 'Free Comet’s outlet (Far row, outlet 1)' }))
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(await saved.findByText('Changing the outlet…')).toBeInTheDocument()
    ended(stream, 2, BLACKOUT_FREED)
    expect(await saved.findByText('Outlet changed.')).toBeInTheDocument()
    expect(saved.getByRole('list', { name: 'Outlet changes' })).toHaveTextContent('Free Blackout’s outlet, Art row, outlet 1Done')
    expect(sent).toEqual(['PUT /api/v2/floor-map', 'DELETE /api/v2/outlets/1/game?asset_id=M0013'])
  })

  it('changes no outlet when the save fails', async () => {
    const sent: string[] = []
    serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json({ error: { code: 'internal', message: 'boom' } }, 500))
        return null
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    const sheet = await review()
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))
    expect(await screen.findByText(/^Not saved/)).toBeInTheDocument()
    expect(screen.queryByRole('dialog', { name: 'Saved' })).toBeNull()
    expect(sent).toEqual(['PUT /api/v2/floor-map'])
  })

  it('stops at the first change refused, and says which weren’t done, each with its strip', async () => {
    const sent: string[] = []
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json(without('M0013', 'M0001')))
        if (url === '/api/v2/outlets/1/game?asset_id=M0013') {
          const running = relabel({ relabel_id: 'r7', kind: 'label', asset_id: null, name: null, plug_id: 7, started_by: 'sam@example.org' })
          return Promise.resolve(json({ error: { code: 'relabel_in_flight', message: 'busy', detail: { relabel: running } } }, 409))
        }
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    await takeOffTheMap(/Comet/)
    await userEvent.click((await review()).getByRole('button', { name: 'Save' }))

    const saved = await savedSheet()
    expect(await saved.findByText('Changed 0 of 2 outlets.')).toBeInTheDocument()
    const lines = within(saved.getByRole('list', { name: 'Outlet changes' })).getAllByRole('listitem')
    expect(lines[0]).toHaveTextContent(/^Free Blackout’s outlet, Art row, outlet 1Not done\. Sam is already naming Coin-op, outlet 1\./)
    expect(lines[1]).toHaveTextContent('Free Comet’s outlet, Far row, outlet 1Not done. Change it from its strip. Its strip')
    expect(within(lines[1]!).getByRole('link', { name: 'The strip for Comet' })).toHaveAttribute('href', '/outlets/D3')
    expect(saved.getByRole('button', { name: 'Done' })).toBeEnabled()
    expect(sent).toEqual(['PUT /api/v2/floor-map', 'DELETE /api/v2/outlets/1/game?asset_id=M0013'])
  })

  it('waits for the outlets before saving, saying it is reading them', async () => {
    serve(operator, { extra: (url) => (url === '/api/v2/strips' ? new Promise<Response>(() => {}) : null) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    const sheet = await review()
    expect(sheet.getByText('Reading the outlets…')).toBeInTheDocument()
    expect(sheet.getByRole('button', { name: 'Save' })).toBeDisabled()
  })

  it('says no outlets will be changed when the strips can’t be read', async () => {
    serve(operator, {
      extra: (url) => (url === '/api/v2/strips' ? Promise.resolve(json({ error: { code: 'internal', message: 'boom' } }, 500)) : null),
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    const sheet = await review()
    expect(await sheet.findByText('The outlets can’t be read, so none will be changed. Change them from Outlets after saving.')).toBeInTheDocument()
    expect(sheet.queryByRole('region', { name: 'Outlets' })).toBeNull()
  })

  it('forgets Review’s answers after a discard', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    const sheet = await review()
    await userEvent.click(sheet.getByRole('radio', { name: 'No change: not plugged in' }))
    await userEvent.click(sheet.getByRole('checkbox', { name: /^Free Blackout’s outlet/ }))
    await userEvent.click(sheet.getByRole('button', { name: 'Keep editing' }))
    await userEvent.click(screen.getByRole('button', { name: 'Discard' }))
    await replaceWith(/Blackout/, 'Replace Blackout with…', /Hulk/)
    expect((await review()).getByRole('radio', { name: 'Blackout’s outlet, Art row, outlet 1' })).toBeChecked()
  })

  it('says the outlets weren’t changed when a save is found to have landed late', async () => {
    let landed = false
    serve(operator, {
      map: () => (landed ? without('M0013') : MAP),
      extra: (url, init) => {
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') {
          landed = true
          return Promise.resolve(json({ error: { code: 'layout_changed', message: 'someone saved', detail: { version: 'v2' } } }, 409))
        }
        return null
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    const sheet = await review()
    await sheet.findByRole('checkbox', { name: /^Free Blackout’s outlet/ })
    await userEvent.click(sheet.getByRole('button', { name: 'Save' }))
    expect(await screen.findByText('Saved. 1 change on the map for everyone. The outlets weren’t changed: Outlets’ loose ends list them.')).toBeInTheDocument()
  })
})

describe('the floor map editor, while outlets change', () => {
  it('asks before leaving, and starts no more once left', async () => {
    const sent: string[] = []
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (init?.method) sent.push(`${init.method} ${url}`)
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json(without('M0013', 'M0001')))
        if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') return started(BLACKOUT_FREED)
        return null
      },
    })
    const { router } = renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    await takeOffTheMap(/Comet/)
    await userEvent.click((await review()).getByRole('button', { name: 'Save' }))
    await (await savedSheet()).findByText('Changing outlet 1 of 2…')

    await act(() => router.navigate('/outlets'))
    const ask = within(await screen.findByRole('alertdialog', { name: 'Leave while outlets are changing?' }))
    await userEvent.click(ask.getByRole('button', { name: 'Leave' }))
    await screen.findByRole('heading', { name: 'Outlets' })
    ended(stream, 2, BLACKOUT_FREED)
    expect(sent).toEqual(['PUT /api/v2/floor-map', 'DELETE /api/v2/outlets/1/game?asset_id=M0013'])
  })

  it('says it lost track of one the stream found no longer running before it was heard to end', async () => {
    const { stream } = serve(operator, {
      extra: (url, init) => {
        if (url === '/api/v2/floor-map' && init?.method === 'PUT') return Promise.resolve(json(without('M0013')))
        if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') return started(BLACKOUT_FREED)
        return null
      },
    })
    renderAt('/floor-map/edit')
    act(() => stream.send(hello))
    await screen.findByRole('list', { name: 'Floor map editor' })
    await takeOffTheMap(/Blackout/)
    await userEvent.click((await review()).getByRole('button', { name: 'Save' }))
    const saved = await savedSheet()
    await saved.findByText('Changing the outlet…')
    act(() => useFloor.getState().noRelabelRunning())
    expect(await saved.findByText(/Not done\. Lost track of it\. Look at its strip\./)).toBeInTheDocument()
  })
})

describe('Outlets’ loose ends', () => {
  const tagged = strip('D4', 'Old row', [outlet('D4', 8, 1, { alias: 'Gone Game - M0777' }), game('D4', 9, 2, 'M0050', 'Xenon')])

  it('lists where the map and the outlets disagree, with what fixes each', async () => {
    serve(operator, { strips: () => [ART, FAR, COIN, tagged] })
    renderAt('/outlets')
    const ends = within(await screen.findByRole('region', { name: 'Loose ends' }))
    // Closed, summed up in a line: the list is opened by hand.
    const summary = ends.getByText('1 game on no outlet · 1 game not on the map · 1 label for no game')
    expect(ends.getByRole('link', { name: 'Plug in The Sports Zone' })).not.toBeVisible()
    await userEvent.click(summary)
    expect(ends.getByRole('link', { name: 'Plug in The Sports Zone' })).toBeVisible()
    const items = ends.getAllByRole('listitem')
    expect(items[0]).toHaveTextContent(/^The Sports ZoneOn the floor map, on no outlet/)
    expect(items[1]).toHaveTextContent(/^XenonOn Old row, outlet 2, not on the floor map/)
    expect(items[2]).toHaveTextContent(/^Gone Game - M0777Old row, outlet 1 is labelled for a game FlipFix doesn’t have/)
    expect(within(items[0]!).getByRole('link', { name: 'Plug in The Sports Zone' })).toHaveAttribute('href', '/outlets/plug-in/M0101')
    // A game on an outlet is a juice game: its name leads to its page.
    expect(within(items[1]!).getByRole('link', { name: 'Xenon' })).toHaveAttribute('href', '/m/M0050')
    expect(within(items[1]!).getByRole('link', { name: 'Place Xenon on the map' })).toHaveAttribute('href', '/floor-map/edit')
    expect(within(items[1]!).getByRole('link', { name: 'The strip for Xenon' })).toHaveAttribute('href', '/outlets/D4')
    expect(within(items[2]!).getByRole('link', { name: 'The strip for Old row, outlet 1' })).toHaveAttribute('href', '/outlets/D4')
  })

  it('offers someone without power control only the way to each strip', async () => {
    serve(viewer, { strips: () => [ART, FAR, COIN, tagged] })
    renderAt('/outlets')
    const ends = within(await screen.findByRole('region', { name: 'Loose ends' }))
    expect(ends.queryByRole('link', { name: /^Plug in/ })).toBeNull()
    expect(ends.queryByRole('link', { name: /^Place .* on the map$/ })).toBeNull()
    expect(ends.getAllByRole('link', { name: /^The strip for / })).toHaveLength(2)
  })

  it('isn’t there when the map and the outlets agree', async () => {
    serve(operator, { map: () => without('M0101') })
    renderAt('/outlets')
    expect(await screen.findByRole('list', { name: 'Strips' })).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Loose ends' })).toBeNull()
  })
})
