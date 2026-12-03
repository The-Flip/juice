import { focusManager } from '@tanstack/react-query'
import { act, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, Machine } from '@/api/schema'
import { useFloor } from '@/floor/store'
import { json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }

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

function serve({
  map = async () => json(MAP),
  machines = async () => json({ machines: MACHINES }),
}: { map?: () => Promise<Response>; machines?: () => Promise<Response> } = {}) {
  stubServer(async (input) => {
    const url = String(input)
    if (url === '/api/v2/me') return json(visitor)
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

  it('does nothing when a tile is tapped, for now', async () => {
    serve()
    renderAt('/')
    const map = await floorMap()
    expect(within(map).queryAllByRole('link')).toEqual([])
    expect(within(map).queryAllByRole('button')).toEqual([])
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
