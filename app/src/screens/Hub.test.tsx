import { focusManager } from '@tanstack/react-query'
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, Machine } from '@/api/schema'
import { useFloor } from '@/floor/store'
import { json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

function machine(fields: Partial<Machine> & Pick<Machine, 'asset_id' | 'name'>): Machine {
  return {
    year: null,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 50,
    status_since: null,
    lock_mode: null,
    pending_command: null,
    ...fields,
  }
}

const MAP: FloorMap = {
  columns: 3,
  rows: 3,
  places: [
    { asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null },
    { asset_id: 'M0025', column: 3, row: 1, name: 'The Sports Zone', short_name: null },
    { asset_id: 'M0018', column: 2, row: 3, name: 'Godzilla (Premium)', short_name: 'Godzilla' },
  ],
}

const MACHINES: Machine[] = [
  machine({ asset_id: 'M0013', name: 'Blackout', status: 'no_draw', activity: null }),
  machine({ asset_id: 'M0018', name: 'Godzilla (Premium)', status: 'playing', activity: 'playing' }),
]

/** What a signed-in person is sent: the same machines, with where each is plugged in. */
const WIRED: Machine[] = MACHINES.map((m, i) => ({ ...m, strip: 'Strip 4', outlet: i + 1 }))

function serve({
  map = async () => json(MAP),
  machines = async () => json({ machines: MACHINES }),
  me = visitor,
}: { map?: () => Promise<Response>; machines?: () => Promise<Response>; me?: object } = {}) {
  stubServer(async (input) => {
    const url = String(input)
    if (url === '/api/v2/me') return json(me)
    if (url === '/api/v2/floor-map') return map()
    if (url === '/api/v2/machines') return machines()
    throw new Error(`unexpected fetch: ${url}`)
  })
}

async function floorMap() {
  return screen.findByRole('list', { name: 'Floor map' })
}

/** The tile whose whole text, as a screen reader hears it, is `text`. */
function tileSaying(map: HTMLElement, text: string) {
  return within(map)
    .getAllByRole('listitem')
    .find((tile) => tile.textContent === text)
}

afterEach(() => {
  focusManager.setFocused(undefined)
  vi.unstubAllGlobals()
})

describe('the floor map on the hub', () => {
  it('says it is loading until the map arrives', async () => {
    serve({ map: () => new Promise(() => {}) })
    renderAt('/')
    expect(await screen.findByText('Loading the floor…')).toBeInTheDocument()
  })

  it('shows every game in reading order, juice games with their status', async () => {
    serve()
    renderAt('/')
    const tiles = within(await floorMap()).getAllByRole('listitem')
    expect(tiles.map((tile) => tile.textContent)).toEqual([
      'Blackout, No draw',
      'The Sports Zone, not monitored by juice',
      'Godzilla, Playing',
    ])
  })

  it('stands each game in its column and row', async () => {
    serve()
    renderAt('/')
    const godzilla = tileSaying(await floorMap(), 'Godzilla, Playing')
    expect(godzilla).toHaveStyle({ gridColumn: '2', gridRow: '3' })
  })

  it('makes every game a button, named as its tile reads', async () => {
    serve()
    renderAt('/')
    const map = await floorMap()
    expect(within(map).getAllByRole('button').map((button) => button.textContent)).toEqual([
      'Blackout, No draw',
      'The Sports Zone, not monitored by juice',
      'Godzilla, Playing',
    ])
    expect(within(map).queryAllByRole('link')).toEqual([])
  })

  it('changes a tile when the stream says its status changed', async () => {
    serve()
    renderAt('/')
    const map = await floorMap()
    act(() =>
      useFloor.getState().takeTick({
        type: 'reading_tick',
        seq: 2,
        machines: [
          {
            asset_id: 'M0018',
            status: 'off',
            activity: null,
            activity_unknown_because: null,
            status_since: null,
            relay: 'off',
            draw_watts: 0,
          },
        ],
      }),
    )
    expect(tileSaying(map, 'Godzilla, Off')).toBeDefined()
  })

  it('says so when the room has no layout', async () => {
    serve({ map: async () => json({ columns: 6, rows: 18, places: [] }) })
    renderAt('/')
    expect(await screen.findByText('No floor layout yet.')).toBeInTheDocument()
  })

  it('shows the error when the map cannot be read', async () => {
    serve({ map: async () => json({ error: { code: 'internal', message: 'boom' } }, 500) })
    renderAt('/')
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Floor map' })).not.toBeInTheDocument()
  })

  it('keeps the map up when a later read fails, with the error above it', async () => {
    let fail = false
    serve({ machines: async () => (fail ? json({ error: { code: 'internal', message: 'database is locked' } }, 500) : json({ machines: MACHINES })) })
    renderAt('/')
    await floorMap()
    fail = true
    // Coming back to the tab reads the machines again, as a reconnect's resync does.
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    expect(await screen.findByText(/database is locked/)).toBeInTheDocument()
    expect(screen.getByRole('list', { name: 'Floor map' })).toBeInTheDocument()
  })

  it("shows the error when the machines can't be read: without them, juice's games can't be told apart", async () => {
    serve({ machines: async () => json({ error: { code: 'internal', message: 'boom' } }, 500) })
    renderAt('/')
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Floor map' })).not.toBeInTheDocument()
  })
})

describe("a game's sheet", () => {
  async function tap(name: RegExp) {
    await userEvent.click(within(await floorMap()).getByRole('button', { name }))
  }

  it("opens on a tap, headed by the game's full name, which leads to its page", async () => {
    serve()
    const { router } = renderAt('/')
    await tap(/^Godzilla/)
    const sheet = screen.getByRole('dialog', { name: 'Godzilla (Premium)' })
    expect(within(sheet).getByText('Playing')).toBeInTheDocument()
    expect(within(sheet).getByRole('link', { name: 'Godzilla (Premium)' })).toHaveAttribute('href', '/m/M0018')
    expect(router.state.location.search).toBe('?game=M0018')
  })

  it('shows a visitor no strip or outlet', async () => {
    serve()
    renderAt('/')
    await tap(/^Godzilla/)
    expect(screen.getByRole('dialog')).not.toHaveTextContent('Strip')
  })

  it('shows someone signed in which strip and outlet', async () => {
    serve({ me: operator, machines: async () => json({ machines: WIRED }) })
    renderAt('/')
    await tap(/^Godzilla/)
    expect(screen.getByRole('dialog')).toHaveTextContent('Strip 4 · outlet 2')
  })

  it('says when a game is locked', async () => {
    serve({ machines: async () => json({ machines: [MACHINES[0], { ...MACHINES[1], lock_mode: 'off' }] }) })
    renderAt('/')
    await tap(/^Godzilla/)
    expect(screen.getByRole('dialog')).toHaveTextContent('Locked off')
  })

  it("says a game juice doesn't monitor is not, and links nowhere", async () => {
    serve()
    renderAt('/')
    await tap(/^The Sports Zone/)
    const sheet = screen.getByRole('dialog', { name: 'The Sports Zone' })
    expect(sheet).toHaveTextContent('juice doesn’t monitor this game: it has no outlet in juice.')
    expect(within(sheet).queryAllByRole('link')).toEqual([])
  })

  it('follows the game live', async () => {
    serve()
    renderAt('/')
    await tap(/^Godzilla/)
    act(() =>
      useFloor.getState().takeTick({
        type: 'reading_tick',
        seq: 2,
        machines: [
          { asset_id: 'M0018', status: 'off', activity: null, activity_unknown_because: null, status_since: null, relay: 'off', draw_watts: 0 },
        ],
      }),
    )
    expect(within(screen.getByRole('dialog')).getByText('Off')).toBeInTheDocument()
  })

  it('closes on Escape, going back to the hub as it was', async () => {
    serve()
    const { router } = renderAt('/')
    await tap(/^Godzilla/)
    await userEvent.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(router.state.location.search).toBe('')
    expect(router.state.historyAction).toBe('POP')
  })

  it('switches to another game tapped while one is open, and closing still goes back to the hub', async () => {
    serve()
    const { router } = renderAt('/')
    await tap(/^Godzilla/)
    await tap(/^Blackout/)
    expect(screen.getAllByRole('dialog')).toHaveLength(1)
    expect(screen.getByRole('dialog', { name: 'Blackout' })).toBeInTheDocument()
    expect(router.state.location.search).toBe('?game=M0013')
    await userEvent.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(router.state.location.search).toBe('')
  })

  it('closes on a tap anywhere but a game', async () => {
    serve()
    renderAt('/')
    await tap(/^Godzilla/)
    await userEvent.click(screen.getByRole('heading', { name: 'Home' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('opens from the address, and closing it there stays on the hub', async () => {
    serve()
    const { router } = renderAt('/?game=M0025')
    expect(await screen.findByRole('dialog', { name: 'The Sports Zone' })).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Close' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(router.state.location.pathname).toBe('/')
    expect(router.state.location.search).toBe('')
  })

  it('opens nothing for a game the address names that is not on the map, and takes it out of the address', async () => {
    serve()
    const { router } = renderAt('/?game=M0999')
    await floorMap()
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    await vi.waitFor(() => expect(router.state.location.search).toBe(''))
  })

  it("tells a screen reader which game's sheet is open", async () => {
    serve()
    renderAt('/')
    await tap(/^Godzilla/)
    const map = await floorMap()
    expect(within(map).getByRole('button', { name: /^Godzilla/ })).toHaveAttribute('aria-expanded', 'true')
    expect(within(map).getByRole('button', { name: /^Blackout/ })).toHaveAttribute('aria-expanded', 'false')
  })

  it('closes again after going back and forward to it', async () => {
    serve()
    const { router } = renderAt('/')
    await tap(/^Godzilla/)
    await userEvent.keyboard('{Escape}')
    await act(() => router.navigate(1))
    expect(await screen.findByRole('dialog', { name: 'Godzilla (Premium)' })).toBeInTheDocument()
    await userEvent.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(router.state.location.search).toBe('')
  })

  it('lets a link outside the sheet go where it leads', async () => {
    serve()
    const { router } = renderAt('/')
    await tap(/^Godzilla/)
    await userEvent.click(screen.getByRole('link', { name: 'Machines' }))
    expect(router.state.location.pathname).toBe('/machines')
  })
})
