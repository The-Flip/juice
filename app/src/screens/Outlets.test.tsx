import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, Outlet, Strip } from '@/api/schema'
import type { Game } from '@/domain/games'
import { json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }
const viewer = { audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@example.org' }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

function outlet(n: number | null, fields: Partial<Outlet> = {}): Outlet {
  return {
    plug_id: n ?? 90,
    alias: 'Unused',
    status: 'off',
    relay: 'off',
    draw_watts: 0,
    status_since: null,
    has_emeter: true,
    machine: null,
    device_id: 'D1',
    outlet: n,
    ...fields,
  }
}

const ART: Strip = {
  device_id: 'D1',
  name: 'Art row',
  named: true,
  kasa_name: 'Power Strip_98E1',
  status: 'reachable',
  since: null,
  circuit_id: null,
  sort_order: null,
  draw_watts: 160,
  unmeasured_outlets: 0,
  outlets: [
    outlet(1, { alias: 'Blackout - M0013', machine: { asset_id: 'M0013', name: 'Blackout' }, status: 'powered', relay: 'on', draw_watts: 120 }),
    outlet(2, { alias: 'West Neon', status: 'powered', relay: 'on', draw_watts: 40 }),
  ],
}

const COIN: Strip = { ...ART, device_id: 'D2', name: 'Coin-op', kasa_name: null, outlets: [outlet(1, { device_id: 'D2', plug_id: 7 })] }

const DUCK: Strip = {
  ...ART,
  device_id: 'P1',
  name: 'Duck Locker - M0037',
  kasa_name: null,
  outlets: [outlet(null, { plug_id: 30, alias: 'Duck Locker - M0037', machine: { asset_id: 'M0037', name: 'Duck Locker' }, status: 'powered', has_emeter: false, draw_watts: null })],
  draw_watts: null,
}

const MAP: FloorMap = {
  columns: 2,
  rows: 2,
  places: [
    { asset_id: 'M0037', column: 1, row: 1, name: 'Duck Locker', short_name: null },
    { asset_id: 'M0013', column: 2, row: 2, name: 'Blackout', short_name: null },
  ],
  version: 'v1',
  unplaced: [],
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

/** A server: /me as given, the strips, the map and the games; `extra` answers anything else. */
function serve(me: object, extra: (url: string, init?: RequestInit) => Promise<Response> | null = () => null) {
  return stubServer(
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      const answer = extra(url, init)
      if (answer) return answer
      if (url === '/api/v2/me') return json(me)
      if (url === '/api/v2/strips') return json({ strips: [COIN, ART, DUCK] })
      if (url === '/api/v2/floor-map') return json(MAP)
      if (url === '/api/v2/machines') return json({ machines: [BLACKOUT] })
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
}

afterEach(() => vi.unstubAllGlobals())

describe('Outlets', () => {
  it('asks a visitor to sign in, and reads no strips', async () => {
    const server = serve(visitor)
    renderAt('/outlets')
    expect(await screen.findByText('Sign in to see the outlets.')).toBeInTheDocument()
    expect(server.mock.calls.map(([url]) => String(url))).not.toContain('/api/v2/strips')
  })

  it('says it is loading until the strips arrive', async () => {
    serve(operator, (url) => (url === '/api/v2/strips' ? new Promise(() => {}) : null))
    renderAt('/outlets')
    expect(await screen.findByText('Loading the strips…')).toBeInTheDocument()
  })

  it('says what went wrong when the strips can’t be read', async () => {
    serve(operator, (url) => (url === '/api/v2/strips' ? Promise.reject(new TypeError('fetch failed')) : null))
    renderAt('/outlets')
    await screen.findByRole('heading', { level: 1, name: 'Outlets' })
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
  })

  it('asks who is looking again when the session ended, so the shell offers to sign in', async () => {
    localStorage.setItem('juice.signedIn', '1')
    let me: object = operator
    serve({}, (url) => {
      if (url === '/api/v2/me') return Promise.resolve(json(me))
      if (url === '/api/v2/strips') {
        me = visitor
        return Promise.resolve(json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401))
      }
      return null
    })
    renderAt('/outlets')
    expect(await screen.findByText('Your session ended. Sign in again to control games.', {}, { timeout: 3000 })).toBeInTheDocument()
  })

  it('says when juice knows no strips yet', async () => {
    serve(operator, (url) => (url === '/api/v2/strips' ? Promise.resolve(json({ strips: [] })) : null))
    renderAt('/outlets')
    expect(await screen.findByText('juice knows no strips yet. They appear once tap reports them.', {}, { timeout: 3000 })).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Strips' })).toBeNull()
  })

  it('lists the strips from the top of the map down, those with no game on it last, and the plugs apart', async () => {
    serve(viewer)
    renderAt('/outlets')
    const strips = await screen.findByRole('list', { name: 'Strips' }, { timeout: 3000 })
    const rows = within(strips).getAllByRole('listitem')
    expect(rows.map((row) => row.textContent)).toEqual([
      expect.stringContaining('Art row'),
      expect.stringContaining('Coin-op'),
    ])
    expect(rows[0]).toHaveTextContent('1 game · 1 open · 160 W')
    expect(rows[1]).toHaveTextContent('No game on the map')
    // A plug is called by the game on it.
    expect(within(screen.getByRole('list', { name: 'Plugs of their own' })).getByRole('link')).toHaveTextContent('Duck Locker')
    expect(screen.getByText('2 strips and 1 plug of its own. 2 outlets have no game.')).toBeInTheDocument()
  })

  it('lights a strip’s games when a game of it is pointed at, and lets go when the pointer leaves', async () => {
    serve(viewer)
    renderAt('/outlets')
    const map = await screen.findByRole('list', { name: 'Floor map' }, { timeout: 3000 })
    const blackout = within(map).getByRole('link', { name: 'Blackout, Art row, outlet 1' })
    const duck = within(map).getByRole('link', { name: 'Duck Locker, a plug of its own' })
    expect(blackout).not.toHaveAttribute('data-lit')
    await userEvent.hover(blackout)
    expect(blackout).toHaveAttribute('data-lit')
    expect(duck).not.toHaveAttribute('data-lit')
    await userEvent.unhover(blackout)
    expect(blackout).not.toHaveAttribute('data-lit')
  })

  it('links every game on the map to its strip', async () => {
    serve(viewer)
    renderAt('/outlets')
    const map = await screen.findByRole('list', { name: 'Floor map' })
    expect(within(map).getByRole('link', { name: 'Blackout, Art row, outlet 1' })).toHaveAttribute('href', '/outlets/D1')
    expect(within(map).getByRole('link', { name: 'Duck Locker, a plug of its own' })).toHaveAttribute('href', '/outlets/P1')
  })
})

describe('a strip', () => {
  it('shows its outlets: a game’s by name and status, an outlet with none by what its label says', async () => {
    serve(viewer)
    renderAt('/outlets/D1')
    expect(await screen.findByRole('heading', { level: 1, name: 'Art row' })).toBeInTheDocument()
    expect(screen.getByText('Power Strip_98E1')).toBeInTheDocument()
    const outlets = within(screen.getByRole('list', { name: 'Outlets' })).getAllByRole('button')
    expect(outlets[0]).toHaveAccessibleName(/^Outlet 1: Blackout\s*Powered/)
    expect(outlets[1]).toHaveTextContent('“West Neon” · powered')
  })

  it('has no Rename for someone who can’t control power', async () => {
    serve(viewer)
    renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 1, name: 'Art row' })
    expect(screen.queryByRole('button', { name: 'Rename' })).toBeNull()
  })

  it('opens the game on an outlet with the game’s own buttons', async () => {
    serve(operator)
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 1: Blackout/ }))
    const sheet = await screen.findByRole('dialog')
    expect(within(sheet).getByRole('link', { name: 'Blackout' })).toHaveAttribute('href', '/m/M0013')
    expect(await within(sheet).findByRole('button', { name: 'Off' })).toBeInTheDocument()
  })

  it('says an outlet with no game has none, and what its label is', async () => {
    serve(operator)
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const sheet = await screen.findByRole('dialog')
    expect(within(sheet).getByRole('heading', { name: 'Outlet 2' })).toBeInTheDocument()
    expect(sheet).toHaveTextContent('No game on this outlet.')
    expect(sheet).toHaveTextContent('Kasa label: West Neon')
  })

  it('switches an outlet with no game off by its own route, and says so', async () => {
    const posts: { url: string; body: unknown }[] = []
    serve(operator, (url, init) => {
      if (init?.method !== 'POST') return null
      posts.push({ url, body: JSON.parse(String(init.body)) })
      return Promise.resolve(
        json(
          {
            command_id: 'c1',
            kind: 'turn_off',
            expect: { relay: 'off' },
            timeout_ms: 23_500,
            stream: '/api/v2/stream',
            terminal_phases: ['confirmed', 'failed', 'timed_out', 'refused', 'superseded'],
          },
          202,
        ),
      )
    })
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const actions = within(within(await screen.findByRole('dialog')).getByRole('region', { name: 'Actions' }))
    // West Neon is on: On would change nothing. No game: nothing to reboot or lock.
    expect(actions.getByRole('button', { name: 'On' })).toBeDisabled()
    expect(actions.queryByRole('button', { name: 'Reboot' })).toBeNull()
    expect(actions.queryByRole('button', { name: 'Lock' })).toBeNull()

    await userEvent.click(actions.getByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(actions.getByRole('status')).toHaveTextContent('Turning off…'))
    expect(posts).toEqual([{ url: '/api/v2/outlets/2/power', body: { on: false } }])
    expect(actions.getByRole('button', { name: 'On' })).toBeDisabled()
    expect(actions.getByRole('button', { name: 'Off' })).toBeDisabled()
  })

  it('says why switching an outlet was refused, and lets it be tried again', async () => {
    serve(operator, (_url, init) =>
      init?.method === 'POST'
        ? Promise.resolve(json({ error: { code: 'not_controllable', message: 'the collector is offline' } }, 409))
        : null,
    )
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const actions = within(within(await screen.findByRole('dialog')).getByRole('region', { name: 'Actions' }))
    await userEvent.click(actions.getByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(actions.getByRole('status')).toHaveTextContent('Couldn’t turn off: the collector is offline'))
    expect(actions.getByRole('button', { name: 'Off' })).toBeEnabled()
  })

  it('reads the strips again when an outlet was already that way: it has no ticks to say so', async () => {
    let reads = 0
    const off = { ...ART, outlets: [ART.outlets[0]!, outlet(2, { alias: 'West Neon' })] }
    serve(operator, (url, init) => {
      if (init?.method === 'POST') return Promise.resolve(json({ ok: true, already: true }))
      if (url !== '/api/v2/strips') return null
      reads += 1
      return Promise.resolve(json({ strips: [COIN, reads > 1 ? off : ART, DUCK] }))
    })
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const actions = within(within(await screen.findByRole('dialog')).getByRole('region', { name: 'Actions' }))
    await userEvent.click(actions.getByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(actions.getByRole('status')).toHaveTextContent('Already off.'))
    // Read again, it was off: On is the one to press.
    await vi.waitFor(() => expect(actions.getByRole('button', { name: 'On' })).toBeEnabled())
    expect(actions.getByRole('button', { name: 'Off' })).toBeDisabled()
  })

  it('says inside an outlet’s sheet when its status couldn’t be read again', async () => {
    let reads = 0
    serve(operator, (url, init) => {
      if (init?.method === 'POST') return Promise.resolve(json({ ok: true, already: true }))
      if (url !== '/api/v2/strips') return null
      reads += 1
      return Promise.resolve(reads > 1 ? json({ error: { code: 'internal', message: 'boom' } }, 500) : json({ strips: [COIN, ART, DUCK] }))
    })
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const sheet = await screen.findByRole('dialog')
    await userEvent.click(within(within(sheet).getByRole('region', { name: 'Actions' })).getByRole('button', { name: 'Off' }))
    expect(await within(sheet).findByRole('alert')).toBeInTheDocument()
    expect(within(sheet).getByRole('button', { name: /Retry/ })).toBeInTheDocument()
    expect(sheet).toHaveTextContent('This outlet’s status is as juice last read it, and may be out of date.')
  })

  it('tells someone without power control that they can’t switch an outlet', async () => {
    serve(viewer)
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 2: Open/ }))
    const sheet = await screen.findByRole('dialog')
    expect(sheet).toHaveTextContent('Your account can’t switch outlets.')
    expect(within(sheet).queryByRole('button', { name: 'Off' })).toBeNull()
  })

  it('says what is on a game’s outlet even before the games are read', async () => {
    serve(operator, (url) => (url === '/api/v2/machines' ? new Promise(() => {}) : null))
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: /^Outlet 1: Blackout/ }))
    const sheet = await screen.findByRole('dialog')
    expect(within(sheet).getByRole('link', { name: 'Blackout' })).toHaveAttribute('href', '/m/M0013')
    expect(sheet).not.toHaveTextContent('No game on this outlet')
    expect(sheet).toHaveTextContent('Loading…')
  })

  it('says when there is no such strip', async () => {
    serve(viewer)
    renderAt('/outlets/NOPE')
    expect(await screen.findByRole('heading', { level: 1, name: 'No such strip' })).toBeInTheDocument()
  })

  it('renames it, and shows the new name at once', async () => {
    const server = serve(operator, (url, init) =>
      url === '/api/v2/strips/D1/name' && init?.method === 'PUT' ? Promise.resolve(json({ ...ART, name: 'Back wall' })) : null,
    )
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: 'Rename' }))
    const sheet = await screen.findByRole('dialog')
    expect(sheet).toHaveTextContent('In the Kasa app it stays “Power Strip_98E1”')
    const name = within(sheet).getByRole('textbox', { name: 'Name' })
    await userEvent.clear(name)
    await userEvent.type(name, 'Back wall')
    await userEvent.click(within(sheet).getByRole('button', { name: 'Save' }))
    expect(await screen.findByRole('heading', { level: 1, name: 'Back wall' })).toBeInTheDocument()
    expect(screen.queryByRole('dialog')).toBeNull()
    const put = server.mock.calls.find(([url, init]) => String(url) === '/api/v2/strips/D1/name' && init?.method === 'PUT')
    expect(JSON.parse(String(put?.[1]?.body))).toEqual({ name: 'Back wall' })
  })

  it('leaves a rename behind on its own strip, so going to another can’t rename that one', async () => {
    serve(operator)
    const { router } = renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: 'Rename' }))
    await userEvent.type(within(await screen.findByRole('dialog')).getByRole('textbox', { name: 'Name' }), ' wing')
    await act(() => router.navigate('/outlets/D2'))
    expect(await screen.findByRole('heading', { level: 1, name: 'Coin-op' })).toBeInTheDocument()
    expect(screen.queryByRole('dialog')).toBeNull()
  })

  it('says when the floor map couldn’t be read again, and keeps the one it has', async () => {
    let mapFails = false
    serve(viewer, (url) => (url === '/api/v2/floor-map' && mapFails ? Promise.reject(new TypeError('fetch failed')) : null))
    const { client } = renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 2, name: 'Where it is' })
    expect(await screen.findByRole('list', { name: 'Floor map' })).toBeInTheDocument()
    mapFails = true
    await act(() => client.refetchQueries({ queryKey: ['floor-map'] }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Can’t reach juice')
    expect(screen.getByRole('list', { name: 'Floor map' })).toBeInTheDocument()
  })

  it('says why a rename came to nothing, and keeps what was typed', async () => {
    serve(operator, (url, init) =>
      url === '/api/v2/strips/D1/name' && init?.method === 'PUT' ? Promise.reject(new TypeError('fetch failed')) : null,
    )
    renderAt('/outlets/D1')
    await userEvent.click(await screen.findByRole('button', { name: 'Rename' }))
    const sheet = await screen.findByRole('dialog')
    const name = within(sheet).getByRole('textbox', { name: 'Name' })
    await userEvent.clear(name)
    await userEvent.type(name, 'Back wall')
    await userEvent.click(within(sheet).getByRole('button', { name: 'Save' }))
    expect(await within(sheet).findByRole('alert')).toHaveTextContent('Not renamed: can’t reach juice.')
    expect(name).toHaveValue('Back wall')
    // Behind the sheet, the name is as it was.
    expect(screen.getByRole('heading', { level: 1, hidden: true })).toHaveTextContent('Art row')
  })
})
