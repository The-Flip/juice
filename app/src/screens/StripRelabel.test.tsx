import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, LabelWrite, Outlet, Relabel, StreamFrame, Strip } from '@/api/schema'
import type { Game } from '@/domain/games'
import { useFloor } from '@/floor/store'
import { controlledStream, json, renderAt } from '@/test-render'

// Moving, freeing and filling outlets from a strip's page: the states the
// fixture server can't arrange (e2e/relabel.spec.ts does the rest for real).

const viewer = { audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@example.org' }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

function outlet(plugId: number, n: number, fields: Partial<Outlet> = {}): Outlet {
  return { plug_id: plugId, alias: 'Unused', status: 'off', relay: 'off', draw_watts: 0, status_since: null, has_emeter: true, machine: null, device_id: 'D1', outlet: n, ...fields }
}

const ART: Strip = {
  device_id: 'D1',
  name: 'Art row',
  named: true,
  kasa_name: null,
  status: 'reachable',
  since: null,
  circuit_id: null,
  sort_order: null,
  draw_watts: 160,
  unmeasured_outlets: 0,
  outlets: [
    outlet(1, 1, { alias: 'Blackout - M0013', machine: { asset_id: 'M0013', name: 'Blackout' }, status: 'powered', relay: 'on', draw_watts: 120 }),
    outlet(2, 2, { alias: 'West Neon', status: 'powered', relay: 'on', draw_watts: 40 }),
  ],
}

const COIN: Strip = { ...ART, device_id: 'D2', name: 'Coin-op', outlets: [outlet(7, 1, { device_id: 'D2' })] }

const MAP: FloorMap = {
  columns: 2,
  rows: 2,
  places: [{ asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null }],
  version: 'v1',
  unplaced: [{ asset_id: 'M0101', name: 'The Sports Zone', short_name: null }],
}

const BLACKOUT: Game = {
  asset_id: 'M0013',
  name: 'Blackout',
  year: 1980,
  status: 'powered',
  activity: null,
  activity_unknown_because: 'uncalibrated',
  relay: 'on',
  draw_watts: 120,
  status_since: null,
  lock_mode: null,
  lock_message: null,
  locked_since: null,
  pending_command: null,
}

function write(plugId: number, before: string, after: string, action: LabelWrite['action'], phase: LabelWrite['phase'], error: string | null = null): LabelWrite {
  return { plug_id: plugId, device_id: plugId === 7 ? 'D2' : 'D1', outlet: 1, before, after, action, phase, error }
}

/** Blackout moved from Art row 1 to Coin-op 1, by Dana. */
function move(state: Relabel['state'], writes: LabelWrite[]): Relabel {
  return {
    relabel_id: 'r1',
    kind: 'put',
    state,
    asset_id: 'M0013',
    name: 'Blackout',
    plug_id: 7,
    shortened: false,
    started_at: '2026-12-06T10:00:00Z',
    started_by: 'dana@example.org',
    writes,
  }
}

const MOVE_PLAN = {
  writes: [
    { plug_id: 1, device_id: 'D1', outlet: 1, before: 'Blackout - M0013', after: 'Unused', action: 'unassign' },
    { plug_id: 7, device_id: 'D2', outlet: 1, before: 'Unused', after: 'Blackout - M0013', action: 'assign' },
  ],
  shortened: false,
}

const FREE_PLAN = { writes: [MOVE_PLAN.writes[0]], shortened: false }

type Answer = (url: string, init?: RequestInit) => Promise<Response> | null

/** A server with a stream the test writes into: /me as given, the strips, the map and the games; `extra` first. */
function serve(me: object, extra: Answer = () => null) {
  const stream = controlledStream()
  const server = vi.fn<typeof fetch>(async (input, init) => {
    const url = String(input)
    const answer = extra(url, init)
    if (answer) return answer
    if (url === '/api/v2/stream') return stream.response
    if (url === '/api/v2/infrastructure') return json({ infrastructure: [] })
    if (url === '/api/v2/me') return json(me)
    if (url === '/api/v2/strips') return json({ strips: [ART, COIN] })
    if (url === '/api/v2/floor-map') return json(MAP)
    if (url === '/api/v2/machines') return json({ machines: [BLACKOUT] })
    if (url.startsWith('/api/v2/power-events')) return json({ events: [] })
    throw new Error(`unexpected fetch: ${init?.method ?? 'GET'} ${url}`)
  })
  vi.stubGlobal('fetch', server)
  return { server, stream }
}

const hello = (current: Relabel | null = null): StreamFrame & { type: 'hello' } => ({
  type: 'hello',
  seq: 1,
  epoch: 'e1',
  current_operation: null,
  current_relabel: current,
  infrastructure: [],
})

beforeEach(() => useFloor.getState().reset())
afterEach(() => vi.unstubAllGlobals())

async function openOutlet(name: RegExp) {
  await userEvent.click(await screen.findByRole('button', { name }))
  return within(await screen.findByRole('dialog'))
}

describe('an outlet’s label on a strip’s page', () => {
  it('tells someone without power control that they can’t change outlets', async () => {
    serve(viewer)
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    const here = within(sheet.getByRole('region', { name: 'This outlet' }))
    expect(here.getByText('Blackout - M0013')).toBeInTheDocument()
    expect(here.getByText('Your account can’t change outlets.')).toBeInTheDocument()
    expect(here.queryByRole('button')).toBeNull()
  })

  it('warns before a move that the game is on, and what it says to do with the cable', async () => {
    serve(operator, (url) => (url.startsWith('/api/v2/outlets/7/game/preview') ? Promise.resolve(json(MOVE_PLAN)) : null))
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Move to another outlet/ }))
    // West Neon is no game's, but has no place in the list: it's on this strip, and the list is of open outlets.
    const coin = within(sheet.getByRole('group', { name: 'Coin-op' }))
    await userEvent.click(coin.getByRole('button', { name: /^Outlet 1/ }))
    expect(await sheet.findByText('Blackout is on. Turn it off before you unplug it.')).toBeInTheDocument()
    expect(sheet.getByRole('heading', { name: 'Move Blackout to Coin-op, outlet 1?' })).toBeInTheDocument()
  })

  it('says the label it replaces on an open outlet, and what is drawing there', async () => {
    const plan = { writes: [{ plug_id: 2, device_id: 'D1', outlet: 2, before: 'West Neon', after: 'Sports Zone - M0101', action: 'assign' }], shortened: false }
    serve(operator, (url) => (url === '/api/v2/outlets/2/game/preview?asset_id=M0101' ? Promise.resolve(json(plan)) : null))
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 2: Open/)
    await userEvent.click(sheet.getByRole('button', { name: 'Put a game on this outlet' }))
    await userEvent.click(within(await sheet.findByRole('group', { name: 'On no outlet' })).getByRole('button', { name: /^The Sports Zone M0101/ }))
    expect(await sheet.findByText('This outlet is labelled “West Neon”. That label is replaced, and something on it is drawing 40 W.')).toBeInTheDocument()
    expect(sheet.getByRole('button', { name: 'Put it here' })).toBeEnabled()
  })

  it('says who is already changing an outlet, and offers nothing to send', async () => {
    const running = { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), started_by: 'sam@example.org' }
    const refused = { error: { code: 'relabel_in_flight', message: 'another change is running', detail: { relabel: running } } }
    serve(operator, (url) => (url.includes('/game/preview') ? Promise.resolve(json(refused, 409)) : null))
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    expect(await sheet.findByText('Sam is already moving Blackout. Try again when that’s done.')).toBeInTheDocument()
    expect(sheet.queryByRole('button', { name: 'Take off the floor' })).toBeNull()
  })

  it('says why a change was refused when sent, and stays on the question', async () => {
    const refused = { error: { code: 'outlet_taken', message: 'taken', detail: { machine: { asset_id: 'M0002', name: 'Cyclone' } } } }
    serve(operator, (url, init) => {
      if (url.startsWith('/api/v2/outlets/7/game/preview')) return Promise.resolve(json(MOVE_PLAN))
      if (url === '/api/v2/outlets/7/game' && init?.method === 'PUT') return Promise.resolve(json(refused, 409))
      return null
    })
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Move to another outlet/ }))
    await userEvent.click(within(sheet.getByRole('group', { name: 'Coin-op' })).getByRole('button', { name: /^Outlet 1/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Move' }))
    expect(await sheet.findByText('Cyclone is on this outlet now. Take it off first.')).toBeInTheDocument()
    expect(sheet.getByRole('button', { name: 'Move' })).toBeEnabled()
  })

  it('shows each write as it goes, and says a move that failed halfway left the game on no outlet', async () => {
    const { stream } = serve(operator, (url, init) => {
      if (url.startsWith('/api/v2/outlets/7/game/preview')) return Promise.resolve(json(MOVE_PLAN))
      if (url === '/api/v2/outlets/7/game' && init?.method === 'PUT') {
        const started = move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'waiting'), write(7, 'Unused', 'Blackout - M0013', 'assign', 'waiting')])
        return Promise.resolve(json({ relabel: started }, 202))
      }
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Move to another outlet/ }))
    await userEvent.click(within(sheet.getByRole('group', { name: 'Coin-op' })).getByRole('button', { name: /^Outlet 1/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Move' }))
    expect(await sheet.findByRole('status')).toHaveTextContent('Moving Blackout to Coin-op, outlet 1…')

    act(() =>
      stream.send({
        type: 'relabel',
        seq: 2,
        relabel: move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'done'), write(7, 'Unused', 'Blackout - M0013', 'assign', 'pending')]),
      }),
    )
    const writes = () => within(sheet.getByRole('list', { name: 'Kasa labels' })).getAllByRole('listitem')
    await vi.waitFor(() => expect(writes()[1]).toHaveTextContent('Writing…'))
    expect(writes()[0]).toHaveTextContent('Done')

    act(() =>
      stream.send({
        type: 'relabel',
        seq: 3,
        relabel: move('failed', [
          write(1, 'Blackout - M0013', 'Unused', 'unassign', 'done'),
          write(7, 'Unused', 'Blackout - M0013', 'assign', 'failed', 'Coin-op did not answer'),
        ]),
      }),
    )
    await vi.waitFor(() =>
      expect(sheet.getByRole('status')).toHaveTextContent('Couldn’t move Blackout. Its old outlet is cleared: if Coin-op, outlet 1’s label isn’t Blackout’s, put it on an outlet again.'),
    )
    expect(writes()[1]).toHaveTextContent('Failed: Coin-op did not answer')
  })

  it('takes a game off the floor map once its outlet is free, reading the map again when someone saved in between', async () => {
    const saves: unknown[] = []
    let reads = 0
    const { stream } = serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') {
        return Promise.resolve(json({ relabel: { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), kind: 'free', plug_id: 1 } }, 202))
      }
      if (url === '/api/v2/floor-map' && !init?.method) {
        reads += 1
        return Promise.resolve(json({ ...MAP, version: `v${reads}` }))
      }
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') {
        const body = JSON.parse(String(init.body)) as { version: string }
        saves.push(body)
        if (saves.length === 1) return Promise.resolve(json({ error: { code: 'layout_changed', message: 'changed', detail: { version: 'v9' } } }, 409))
        return Promise.resolve(json({ ...MAP, places: [], version: 'v10' }))
      }
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    expect(await sheet.findByRole('checkbox', { name: 'Also take Blackout off the floor map' })).toBeChecked()
    await userEvent.click(sheet.getByRole('button', { name: 'Take off the floor' }))
    await sheet.findByRole('status')
    // Nothing is taken off the map before the outlet is free.
    expect(saves).toEqual([])

    act(() =>
      stream.send({
        type: 'relabel',
        seq: 2,
        relabel: { ...move('done', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'done')]), kind: 'free', plug_id: 1 },
      }),
    )
    expect(await sheet.findByText('Taken off the floor map.')).toBeInTheDocument()
    expect(sheet.getByRole('status')).toHaveTextContent('Took Blackout off the floor.')
    // Saved again from the layout read after the refusal, without Blackout.
    const [first, second] = saves as { version: string; places: unknown[] }[]
    expect(second!.places).toEqual([])
    expect(second!.version).not.toBe(first!.version)
  })

  it('says it lost track of a change the stream never ended, and that the game may still be on the floor map', async () => {
    const { stream } = serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') {
        return Promise.resolve(json({ relabel: { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), kind: 'free', plug_id: 1 } }, 202))
      }
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') throw new Error('the map should not be saved')
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Take off the floor' }))
    await sheet.findByRole('status')
    // A new connection finds none running, never having heard how it ended.
    act(() => stream.send({ ...hello(), seq: 2, epoch: 'e2' }))
    await vi.waitFor(() =>
      expect(sheet.getByRole('status')).toHaveTextContent('Lost track of taking Blackout off the floor. Look at the outlets to see where it is.'),
    )
    expect(
      await sheet.findByText('Still on the floor map: juice lost track of the change. If its outlet is free, take it off in Edit floor map.'),
    ).toBeInTheDocument()
  })

  it('leaves the game on the floor map when its outlet wasn’t freed, and says so on the strip’s page once the sheet is closed', async () => {
    const { stream } = serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') {
        return Promise.resolve(json({ relabel: { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), kind: 'free', plug_id: 1 } }, 202))
      }
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') throw new Error('the map should not be saved')
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Take off the floor' }))
    await sheet.findByRole('status')
    // Closed while the label is still being written.
    await userEvent.keyboard('{Escape}')
    act(() =>
      stream.send({
        type: 'relabel',
        seq: 2,
        relabel: { ...move('failed', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'failed', 'refused')]), kind: 'free', plug_id: 1 },
      }),
    )
    const line = within(await screen.findByRole('region', { name: 'Outlet change' }))
    await vi.waitFor(() => expect(line.getByRole('status')).toHaveTextContent('Couldn’t take Blackout off the floor. Look at the outlet to see where it stands.'))
    expect(await line.findByText('Left on the floor map, since its outlet wasn’t freed.')).toBeInTheDocument()
  })

  it('keeps how the floor map step went on the strip’s page when the sheet is closed before it is saved', async () => {
    let save!: (answer: Response) => void
    const { stream } = serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') {
        return Promise.resolve(json({ relabel: { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), kind: 'free', plug_id: 1 } }, 202))
      }
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') return new Promise<Response>((resolve) => (save = resolve))
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Take off the floor' }))
    await sheet.findByRole('status')
    act(() =>
      stream.send({
        type: 'relabel',
        seq: 2,
        relabel: { ...move('done', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'done')]), kind: 'free', plug_id: 1 },
      }),
    )
    expect(await sheet.findByText('Taking it off the floor map…')).toBeInTheDocument()
    await userEvent.keyboard('{Escape}')
    // Not put away with the sheet: the floor map step hasn't said how it went.
    const line = within(await screen.findByRole('region', { name: 'Outlet change' }))
    expect(line.getByText('Taking it off the floor map…')).toBeInTheDocument()
    await act(async () => save(json({ error: { code: 'bad_request', message: 'no' } }, 400)))
    expect(
      await line.findByText('Its outlet is free, but it is still on the floor map: juice refused: no Take it off in Edit floor map.'),
    ).toBeInTheDocument()
  })

  it('can’t be cancelled while it is being sent', async () => {
    serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') return new Promise<Response>(() => {})
      return null
    })
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Take off the floor' }))
    expect(await sheet.findByRole('button', { name: 'Sending…' })).toBeDisabled()
    expect(sheet.getByRole('button', { name: 'Cancel' })).toBeDisabled()
  })

  it('asks who is looking again when the question finds the session ended', async () => {
    localStorage.setItem('juice.signedIn', '1')
    let me: object = operator
    serve({}, (url) => {
      if (url === '/api/v2/me') return Promise.resolve(json(me))
      if (url === '/api/v2/outlets/1/game/preview') {
        me = { audience: 'anonymous', capabilities: [] }
        return Promise.resolve(json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401))
      }
      return null
    })
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    expect(await screen.findByText('Your session ended. Sign in again to control games.', {}, { timeout: 3000 })).toBeInTheDocument()
  })

  it('says it lost track of a change when the stream dropped frames, until word of it comes again', async () => {
    const { stream } = serve(operator)
    renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 1, name: 'Art row' })
    const running = move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending'), write(7, 'Unused', 'Blackout - M0013', 'assign', 'waiting')])
    act(() => stream.send(hello(running)))
    const line = within(await screen.findByRole('region', { name: 'Outlet change' }))
    act(() => stream.send({ type: 'resync_required', seq: 2 }))
    await vi.waitFor(() => expect(line.getByRole('status')).toHaveTextContent('Lost track of moving Blackout.'))
    act(() => stream.send({ type: 'relabel', seq: 3, relabel: { ...running, state: 'done' } }))
    await vi.waitFor(() => expect(line.getByRole('status')).toHaveTextContent('Moved Blackout to Coin-op, outlet 1.'))
  })

  it('stops offering to send when the question is asked again and refused', async () => {
    let refuse = false
    serve(operator, (url) => {
      if (url !== '/api/v2/outlets/1/game/preview') return null
      return Promise.resolve(refuse ? json({ error: { code: 'not_controllable', message: 'Art row can’t be reached' } }, 409) : json(FREE_PLAN))
    })
    const { client } = renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await sheet.findByRole('button', { name: 'Take off the floor' })
    refuse = true
    await act(() => client.refetchQueries({ queryKey: ['relabel-preview'] }))
    expect(await sheet.findByText('juice refused: Art row can’t be reached')).toBeInTheDocument()
    expect(sheet.queryByRole('button', { name: 'Take off the floor' })).toBeNull()
    expect(sheet.queryByRole('list', { name: 'Kasa labels' })).toBeNull()
  })

  it('names the game it sent a change for, leading to its page', async () => {
    serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/1/game/preview') return Promise.resolve(json(FREE_PLAN))
      if (url === '/api/v2/outlets/1/game?asset_id=M0013' && init?.method === 'DELETE') {
        return Promise.resolve(json({ relabel: { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), kind: 'free', plug_id: 1 } }, 202))
      }
      return null
    })
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    await userEvent.click(sheet.getByRole('button', { name: /^Take off the floor/ }))
    await userEvent.click(await sheet.findByRole('button', { name: 'Take off the floor' }))
    expect(await sheet.findByRole('link', { name: 'Blackout' })).toHaveAttribute('href', '/m/M0013')
  })

  it('names an outlet with no game, starting from what its label says', async () => {
    const puts: unknown[] = []
    const named = { plug_id: 2, device_id: 'D1', outlet: 2, before: 'West Neon', after: 'East Neon', action: 'label' } as const
    const { server, stream } = serve(operator, (url, init) => {
      if (url === '/api/v2/outlets/2/label/preview?label=East%20Neon') return Promise.resolve(json({ writes: [named], shortened: false }))
      if (url === '/api/v2/outlets/2/label' && init?.method === 'PUT') {
        puts.push(JSON.parse(String(init.body)))
        const started: Relabel = { ...move('running', [{ ...named, phase: 'pending', error: null } as LabelWrite]), kind: 'label', asset_id: null, name: null, plug_id: 2 }
        return Promise.resolve(json({ relabel: started }, 202))
      }
      return null
    })
    renderAt('/outlets/D1')
    act(() => stream.send(hello()))
    const sheet = await openOutlet(/^Outlet 2: Open/)
    await userEvent.click(sheet.getByRole('button', { name: 'Name this outlet' }))
    const field = sheet.getByRole('textbox', { name: 'Name' })
    expect(field).toHaveValue('West Neon')
    await userEvent.clear(field)
    // Enter goes on, as Next does: not Back, the button before it.
    await userEvent.type(field, 'East Neon{Enter}')
    expect(await sheet.findByRole('heading', { name: 'Name Art row, outlet 2 “East Neon”?' })).toBeInTheDocument()
    await userEvent.click(sheet.getByRole('button', { name: 'Name it' }))
    expect(await sheet.findByRole('status')).toHaveTextContent('Naming Art row, outlet 2…')
    expect(puts).toEqual([{ label: 'East Neon' }])
    // No game: the sheet's heading is the outlet, not a link.
    expect(sheet.getByRole('heading', { name: 'Art row, outlet 2' })).toBeInTheDocument()

    // A naming moves no game, so no `assignments` frame says to: its end re-reads the strips.
    const readsBefore = server.mock.calls.filter(([url]) => String(url) === '/api/v2/strips').length
    act(() =>
      stream.send({
        type: 'relabel',
        seq: 2,
        relabel: { ...move('done', [{ ...named, phase: 'done', error: null } as LabelWrite]), kind: 'label', asset_id: null, name: null, plug_id: 2 },
      }),
    )
    await vi.waitFor(() => expect(server.mock.calls.filter(([url]) => String(url) === '/api/v2/strips').length).toBeGreaterThan(readsBefore))
  })

  it('starts empty on a spare, and says why a name was refused', async () => {
    const refused = { error: { code: 'bad_request', message: '“M0042 sign” has an asset id in it' } }
    serve(operator, (url) => (url.startsWith('/api/v2/outlets/7/label/preview') ? Promise.resolve(json(refused, 400)) : null))
    renderAt('/outlets/D2')
    const sheet = await openOutlet(/^Outlet 1: Open/)
    await userEvent.click(sheet.getByRole('button', { name: 'Name this outlet' }))
    const field = sheet.getByRole('textbox', { name: 'Name' })
    expect(field).toHaveValue('')
    await userEvent.type(field, 'M0042 sign')
    await userEvent.click(sheet.getByRole('button', { name: 'Next' }))
    expect(await sheet.findByText('juice refused: “M0042 sign” has an asset id in it')).toBeInTheDocument()
    expect(sheet.queryByRole('button', { name: 'Name it' })).toBeNull()
    // Back to the field with what was typed, to fix it.
    await userEvent.click(sheet.getByRole('button', { name: 'Cancel' }))
    expect(sheet.getByRole('textbox', { name: 'Name' })).toHaveValue('M0042 sign')
  })

  it('offers no name for a game’s outlet: its label is the game’s', async () => {
    serve(operator)
    renderAt('/outlets/D1')
    const sheet = await openOutlet(/^Outlet 1: Blackout/)
    expect(sheet.queryByRole('button', { name: 'Name this outlet' })).toBeNull()
  })

  it('shows on the strip’s page a change someone else is making, and how it ended until dismissed', async () => {
    const { stream } = serve(operator)
    renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 1, name: 'Art row' })
    const running = { ...move('running', [write(1, 'Blackout - M0013', 'Unused', 'unassign', 'pending')]), started_by: 'sam@example.org' }
    act(() => stream.send(hello(running)))
    const line = within(await screen.findByRole('region', { name: 'Outlet change' }))
    expect(line.getByRole('status')).toHaveTextContent('Sam is moving Blackout to Coin-op, outlet 1…')
    expect(line.queryByRole('button', { name: 'Dismiss' })).toBeNull()

    act(() => stream.send({ type: 'relabel', seq: 2, relabel: { ...running, state: 'done' } }))
    await vi.waitFor(() => expect(line.getByRole('status')).toHaveTextContent('Moved Blackout to Coin-op, outlet 1.'))
    await userEvent.click(line.getByRole('button', { name: 'Dismiss' }))
    expect(screen.queryByRole('region', { name: 'Outlet change' })).toBeNull()
  })
})
