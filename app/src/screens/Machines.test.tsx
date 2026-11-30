import { focusManager } from '@tanstack/react-query'
import { act, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Machine } from '@/api/schema'
import { json, renderAt } from '@/test-render'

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
  vi.stubGlobal('fetch', fetchStub)
  return fetchStub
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
    vi.stubGlobal('fetch', fetchStub)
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
