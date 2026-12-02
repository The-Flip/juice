import { focusManager } from '@tanstack/react-query'
import { act, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Machine } from '@/api/schema'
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

/** A server that answers /me as a visitor, and /machines however the test says. */
function serve(machines: () => Promise<Response>) {
  const fetchStub = vi.fn<typeof fetch>(async (input) => {
    const url = String(input)
    if (url === '/api/v2/me') return json(visitor)
    if (url === '/api/v2/machines') return machines()
    throw new Error(`unexpected fetch: ${url}`)
  })
  stubServer(fetchStub)
  return fetchStub
}

/** The machines in the list, in order, by which of `names` each row's link is named for. */
function rowNames(list: HTMLElement, names: readonly string[]): (string | undefined)[] {
  return within(list)
    .getAllByRole('link')
    .map((link) => names.find((name) => link.textContent?.startsWith(name)))
}

afterEach(() => {
  focusManager.setFocused(undefined)
  vi.unstubAllGlobals()
})

describe('Machines', () => {
  it('says it is loading until the list arrives', async () => {
    serve(() => new Promise(() => {}))
    renderAt('/machines')
    expect(await screen.findByText('Loading machines…')).toBeInTheDocument()
  })

  it('lists machines A–Z, each with its status in words', async () => {
    serve(async () =>
      json({
        machines: [
          machine({ asset_id: 'M0004', name: 'Monopoly', status: 'playing', activity: 'playing' }),
          machine({ asset_id: 'M0008', name: 'The Addams Family', status: 'unreachable', activity: null }),
          machine({ asset_id: 'M0001', name: 'Blackout', status: 'no_draw', activity: null }),
        ],
      }),
    )
    renderAt('/machines')
    const list = await screen.findByRole('list', { name: 'Machines' })
    const rows = within(list).getAllByRole('listitem')
    expect(rows).toHaveLength(3)
    expect(within(rows[0]!).getByText('The Addams Family')).toBeInTheDocument()
    expect(rows[0]).toHaveTextContent('Unreachable')
    expect(within(rows[1]!).getByText('Blackout')).toBeInTheDocument()
    expect(rows[1]).toHaveTextContent('No draw')
    expect(within(rows[2]!).getByText('Monopoly')).toBeInTheDocument()
    expect(rows[2]).toHaveTextContent('Playing')
    expect(screen.getByText('3 machines')).toBeInTheDocument()
  })

  it('sorts by status from the menu, and re-sorts as statuses change on the stream', async () => {
    serve(async () =>
      json({
        machines: [
          machine({ asset_id: 'M0004', name: 'Monopoly', status: 'off', activity: null }),
          machine({ asset_id: 'M0003', name: 'Comet', status: 'attract' }),
          machine({ asset_id: 'M0008', name: 'The Addams Family', status: 'unreachable', activity: null }),
          machine({ asset_id: 'M0001', name: 'Blackout', status: 'off', activity: null }),
        ],
      }),
    )
    renderAt('/machines')
    const list = await screen.findByRole('list', { name: 'Machines' })
    const names = () => rowNames(list, ['The Addams Family', 'Comet', 'Monopoly', 'Blackout'])
    expect(names()).toEqual(['The Addams Family', 'Blackout', 'Comet', 'Monopoly'])

    await userEvent.click(screen.getByRole('button', { name: 'Sort: A–Z' }))
    await userEvent.click(await screen.findByRole('menuitemradio', { name: 'Status' }))
    expect(screen.getByRole('button', { name: 'Sort: Status' })).toBeInTheDocument()
    expect(names()).toEqual(['The Addams Family', 'Comet', 'Blackout', 'Monopoly'])

    // Monopoly is being played now.
    act(() =>
      useFloor.getState().takeTick({
        type: 'reading_tick',
        seq: 1,
        machines: [
          {
            asset_id: 'M0004',
            status: 'playing',
            activity: 'playing',
            activity_unknown_because: null,
            relay: 'on',
            draw_watts: 180,
            status_since: null,
          },
        ],
      }),
    )
    expect(names()).toEqual(['The Addams Family', 'Monopoly', 'Comet', 'Blackout'])
  })

  it('sorts by year, oldest first, from the address', async () => {
    serve(async () =>
      json({
        machines: [
          machine({ asset_id: 'M0028', name: 'Pokemon (Premium)' }),
          machine({ asset_id: 'M0001', name: 'Blackout', year: 1980 }),
          machine({ asset_id: 'M0027', name: 'Asteroids (Arcade)', year: 1979 }),
        ],
      }),
    )
    renderAt('/machines?sort=year')
    const list = await screen.findByRole('list', { name: 'Machines' })
    expect(rowNames(list, ['Asteroids (Arcade)', 'Blackout', 'Pokemon (Premium)'])).toEqual([
      'Asteroids (Arcade)',
      'Blackout',
      'Pokemon (Premium)',
    ])
    expect(screen.getByRole('button', { name: 'Sort: Year' })).toBeInTheDocument()
    expect(within(list).getAllByRole('link')[0]).toHaveAttribute('href', '/m/M0027')
  })

  it('links each machine to its page by asset tag', async () => {
    serve(async () => json({ machines: [machine({ asset_id: 'M0003', name: 'Comet' })] }))
    renderAt('/machines')
    const list = await screen.findByRole('list', { name: 'Machines' })
    expect(within(list).getByRole('link', { name: /Comet/ })).toHaveAttribute('href', '/m/M0003')
  })

  it('says when a machine is locked, and which way', async () => {
    serve(async () =>
      json({ machines: [machine({ asset_id: 'M0009', name: 'Medieval Madness', status: 'off', relay: 'off', lock_mode: 'off' })] }),
    )
    renderAt('/machines')
    const row = within(await screen.findByRole('list', { name: 'Machines' })).getByRole('listitem')
    expect(row).toHaveTextContent('Off')
    expect(row).toHaveTextContent('Locked off')
  })

  it('leaves out why juice cannot tell what a machine is doing: that is for its page', async () => {
    serve(async () =>
      json({
        machines: [
          machine({ asset_id: 'S0002', name: 'No Good Gofers', status: 'powered', activity: null, activity_unknown_because: 'unmetered' }),
        ],
      }),
    )
    renderAt('/machines')
    const row = within(await screen.findByRole('list', { name: 'Machines' })).getByRole('listitem')
    expect(row).toHaveTextContent('Powered')
    expect(row).not.toHaveTextContent(/meter|measurable/i)
  })

  it('leaves out a command in flight, which this snapshot could never show ending', async () => {
    serve(async () =>
      json({
        machines: [
          machine({
            asset_id: 'M0003',
            name: 'Comet',
            status: 'no_draw',
            activity: null,
            pending_command: { command_id: 'c1', kind: 'reboot', phase: 'awaiting_relay', attempt: 1 },
          }),
        ],
      }),
    )
    renderAt('/machines')
    const row = within(await screen.findByRole('list', { name: 'Machines' })).getByRole('listitem')
    expect(row).toHaveTextContent('No draw')
    expect(row).not.toHaveTextContent(/reboot/i)
  })

  it('says so when there are no machines', async () => {
    serve(async () => json({ machines: [] }))
    renderAt('/machines')
    expect(await screen.findByText('No machines are assigned yet.')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Machines' })).not.toBeInTheDocument()
  })

  it('says it could not load the list, and Retry tries again', async () => {
    let calls = 0
    serve(async () => {
      calls += 1
      if (calls === 1) throw new TypeError('Failed to fetch')
      return json({ machines: [machine({ asset_id: 'M0001', name: 'Blackout' })] })
    })
    renderAt('/machines')
    expect(await screen.findByText(/can.t reach juice/i)).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('list', { name: 'Machines' })).toBeInTheDocument()
    expect(screen.queryByText(/can.t reach juice/i)).not.toBeInTheDocument()
  })

  it('says a refetch failed even when the list it has is empty', async () => {
    let calls = 0
    serve(async () => {
      calls += 1
      if (calls === 1) return json({ machines: [] })
      throw new TypeError('Failed to fetch')
    })
    renderAt('/machines')
    expect(await screen.findByText('No machines are assigned yet.')).toBeInTheDocument()
    // Leaving the tab and coming back.
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    await waitFor(() => expect(calls).toBe(2))
    expect(await screen.findByText(/can.t reach juice/i)).toBeInTheDocument()
  })

  it('retries everything that failed from either Retry', async () => {
    let up = false
    const fetchStub = vi.fn<typeof fetch>(async (input) => {
      if (!up) throw new TypeError('Failed to fetch')
      return String(input) === '/api/v2/me' ? json(visitor) : json({ machines: [machine({ asset_id: 'M0001', name: 'Blackout' })] })
    })
    stubServer(fetchStub)
    renderAt('/machines')
    await waitFor(() => expect(screen.getAllByRole('button', { name: 'Retry' })).toHaveLength(2))
    up = true
    await userEvent.click(screen.getAllByRole('button', { name: 'Retry' })[0]!)
    expect(await screen.findByRole('list', { name: 'Machines' })).toBeInTheDocument()
    expect(await screen.findByRole('link', { name: 'Sign in' })).toBeInTheDocument()
    expect(screen.queryByText(/can.t reach juice/i)).not.toBeInTheDocument()
  })

  it('is in the bottom bar, marked as the current screen', async () => {
    serve(async () => json({ machines: [] }))
    renderAt('/machines')
    const nav = await screen.findByRole('navigation', { name: 'Main' })
    expect(within(nav).getByRole('link', { name: 'Machines' })).toHaveAttribute('aria-current', 'page')
    expect(within(nav).getByRole('link', { name: 'Home' })).not.toHaveAttribute('aria-current')
  })
})

describe('Searching Machines', () => {
  const three = async () =>
    json({
      machines: [
        machine({ asset_id: 'M0011', name: 'Attack From Mars', status: 'playing', activity: 'playing' }),
        machine({ asset_id: 'M0006', name: 'Revenge From Mars' }),
        machine({ asset_id: 'M0021', name: 'Whirlwind' }),
      ],
    })
  const field = () => screen.getByRole('searchbox', { name: 'Search machines' })
  const rows = () => within(screen.getByRole('list', { name: 'Machines' })).getAllByRole('listitem')

  it('narrows the list as you type, and says how many of all match', async () => {
    serve(three)
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.type(field(), 'mars')
    expect(rows().map((r) => r.textContent)).toEqual(['Attack From MarsPlaying', 'Revenge From MarsAttract'])
    expect(screen.getByText('2 of 3 machines')).toBeInTheDocument()
  })

  it('starts from the search in the address', async () => {
    serve(three)
    renderAt('/machines?q=whirl')
    await screen.findByRole('list', { name: 'Machines' })
    expect(field()).toHaveValue('whirl')
    expect(rows()).toHaveLength(1)
  })

  it('opens the one match on Enter', async () => {
    const attack = machine({ asset_id: 'M0011', name: 'Attack From Mars', status: 'playing', activity: 'playing' })
    stubServer(async (input) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(visitor)
      if (url === '/api/v2/machines') return three()
      if (url === '/api/v2/machines/M0011') return json(attack)
      throw new Error(`unexpected fetch: ${url}`)
    })
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.type(field(), 'att mars{Enter}')
    expect(await screen.findByRole('heading', { level: 1, name: 'Attack From Mars' })).toBeInTheDocument()
  })

  it('comes back up from a machine to the list as it was left', async () => {
    const revenge = machine({ asset_id: 'M0006', name: 'Revenge From Mars' })
    stubServer(async (input) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(visitor)
      if (url === '/api/v2/machines') return three()
      if (url === '/api/v2/machines/M0006') return json(revenge)
      throw new Error(`unexpected fetch: ${url}`)
    })
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.type(field(), 'mars')
    // At once, before the address has caught up with the typing.
    await userEvent.click(screen.getByRole('link', { name: /Revenge From Mars/ }))
    await screen.findByRole('heading', { level: 1, name: 'Revenge From Mars' })
    await userEvent.click(within(screen.getByRole('main')).getByRole('link', { name: 'Machines' }))
    expect(await screen.findByRole('searchbox', { name: 'Search machines' })).toHaveValue('mars')
    expect(rows()).toHaveLength(2)
  })

  it('goes up to the whole list from a machine reached some other way', async () => {
    const revenge = machine({ asset_id: 'M0006', name: 'Revenge From Mars' })
    stubServer(async (input) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(visitor)
      if (url === '/api/v2/machines') return three()
      if (url === '/api/v2/machines/M0006') return json(revenge)
      throw new Error(`unexpected fetch: ${url}`)
    })
    renderAt('/m/M0006')
    await screen.findByRole('heading', { level: 1, name: 'Revenge From Mars' })
    await userEvent.click(within(screen.getByRole('main')).getByRole('link', { name: 'Machines' }))
    expect(await screen.findByRole('searchbox', { name: 'Search machines' })).toHaveValue('')
    expect(rows()).toHaveLength(3)
  })

  it('puts the keyboard away on Enter with several matches, and stays', async () => {
    serve(three)
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.type(field(), 'mars{Enter}')
    expect(field()).not.toHaveFocus()
    expect(screen.getByRole('heading', { level: 1, name: 'Machines' })).toBeInTheDocument()
    expect(rows()).toHaveLength(2)
  })

  it('shows every machine again from Machines in the bar', async () => {
    serve(three)
    renderAt('/machines?q=mars')
    await screen.findByRole('list', { name: 'Machines' })
    expect(rows()).toHaveLength(2)
    await userEvent.click(within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', { name: 'Machines' }))
    expect(field()).toHaveValue('')
    expect(rows()).toHaveLength(3)
  })

  it('says when nothing matches, and Clear brings everything back', async () => {
    serve(three)
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.type(field(), 'xyzzy')
    expect(screen.getByText('No machine matches “xyzzy”.')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Machines' })).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Clear' }))
    expect(field()).toHaveValue('')
    expect(field()).toHaveFocus()
    expect(rows()).toHaveLength(3)
    expect(screen.getByText('3 machines')).toBeInTheDocument()
  })

  it('clears from the field’s own button', async () => {
    serve(three)
    renderAt('/machines?q=mars')
    await screen.findByRole('list', { name: 'Machines' })
    await userEvent.click(screen.getByRole('button', { name: 'Clear search' }))
    expect(field()).toHaveValue('')
    expect(field()).toHaveFocus()
    expect(screen.queryByRole('button', { name: 'Clear search' })).not.toBeInTheDocument()
  })

  it('waits for a tap on a phone, where a keyboard would cover the list', async () => {
    serve(three)
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    expect(field()).not.toHaveFocus()
  })

  it('is ready to type into on a wider screen', async () => {
    vi.stubGlobal('matchMedia', (query: string) => ({ matches: query === '(min-width: 768px)' }))
    serve(three)
    renderAt('/machines')
    await screen.findByRole('list', { name: 'Machines' })
    expect(field()).toHaveFocus()
  })
})
