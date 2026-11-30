import { focusManager } from '@tanstack/react-query'
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Machine } from '@/api/schema'
import { json, renderAt } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }

const comet: Machine = {
  asset_id: 'M0003',
  name: 'Comet',
  year: 1985,
  status: 'abandoned',
  activity: 'abandoned',
  activity_unknown_because: null,
  relay: 'on',
  draw_watts: 220.4,
  status_since: '2026-11-30T12:18:00+00:00',
  lock_mode: null,
  pending_command: null,
}

/** A server that answers /me as a visitor, and the machine however the test says. */
function serve(answer: () => Promise<Response>) {
  vi.stubGlobal(
    'fetch',
    vi.fn<typeof fetch>(async (input) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(visitor)
      if (url.startsWith('/api/v2/machines/')) return answer()
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
}

function statusRegion() {
  return screen.getByRole('region', { name: 'Status' })
}

afterEach(() => {
  focusManager.setFocused(undefined)
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Machine', () => {
  it('says it is loading until the machine arrives', async () => {
    serve(() => new Promise(() => {}))
    renderAt('/m/M0003')
    expect(await screen.findByText('Loading…')).toBeInTheDocument()
  })

  it('names the machine and says what it is doing, how long for, and its draw', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: Date.parse('2026-11-30T12:30:00+00:00') })
    serve(async () => json(comet))
    renderAt('/m/M0003')
    expect(await screen.findByRole('heading', { level: 1, name: 'Comet' })).toBeInTheDocument()
    expect(screen.getByText('M0003 · 1985')).toBeInTheDocument()
    expect(statusRegion()).toHaveTextContent('Abandoned')
    expect(statusRegion()).toHaveTextContent('Drawing power for 12 min')
    expect(statusRegion()).toHaveTextContent('220 W')
  })

  it('keeps the time current while the page stays open', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: Date.parse('2026-11-30T12:30:00+00:00') })
    serve(async () => json({ ...comet, status: 'no_draw', activity: null, activity_unknown_because: 'not_drawing' }))
    renderAt('/m/M0003')
    expect(await screen.findByText('No draw for 12 min')).toBeInTheDocument()
    await act(() => vi.advanceTimersByTimeAsync(60_000))
    expect(screen.getByText('No draw for 13 min')).toBeInTheDocument()
  })

  it('says why juice can’t tell what a powered machine is doing, and that its draw isn’t measured', async () => {
    serve(async () =>
      json({ ...comet, status: 'powered', activity: null, activity_unknown_because: 'unmetered', draw_watts: null }),
    )
    renderAt('/m/M0003')
    await screen.findByRole('heading', { level: 1, name: 'Comet' })
    expect(statusRegion()).toHaveTextContent('No meter: play time not measurable')
    expect(statusRegion()).toHaveTextContent('Not measured')
  })

  it('says which way it is locked', async () => {
    serve(async () => json({ ...comet, status: 'off', activity: null, relay: 'off', lock_mode: 'off' }))
    renderAt('/m/M0003')
    await screen.findByRole('heading', { level: 1, name: 'Comet' })
    expect(statusRegion()).toHaveTextContent('Locked off')
  })

  it('shows where it is plugged in only when the server sends it, to someone signed in', async () => {
    serve(async () => json({ ...comet, plug_id: 7, device_id: 'd1', strip: 'Row 1', outlet: 3, calibration: { calibrated: true } }))
    renderAt('/m/M0003')
    expect(await screen.findByText('Strip Row 1 · outlet 3')).toBeInTheDocument()
  })

  it('says there is no such machine for an unknown asset tag', async () => {
    serve(async () => json({ error: { code: 'unknown_machine', message: 'no machine with asset id NOPE' } }, 404))
    renderAt('/m/NOPE')
    expect(await screen.findByRole('heading', { level: 1, name: 'No machine NOPE' })).toBeInTheDocument()
    expect(within(screen.getByRole('main')).getByRole('link', { name: 'Machines' })).toHaveAttribute('href', '/machines')
  })

  it('keeps saying there is no such machine when the tab is focused again', async () => {
    let calls = 0
    serve(async () => {
      calls += 1
      return json({ error: { code: 'unknown_machine', message: 'no machine with asset id NOPE' } }, 404)
    })
    renderAt('/m/NOPE')
    await screen.findByRole('heading', { level: 1, name: 'No machine NOPE' })
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    // Long enough for a refetch, had one started, to show.
    await act(() => new Promise((resolve) => setTimeout(resolve, 50)))
    expect(screen.getByRole('heading', { level: 1, name: 'No machine NOPE' })).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(calls).toBe(1)
  })

  it('tells a visitor that two outlets claim the machine, without asking them to fix it', async () => {
    serve(async () => json({ error: { code: 'ambiguous_assignment', message: 'two outlets' } }, 409))
    renderAt('/m/M0021')
    expect(await screen.findByText('juice can’t tell which outlet this machine is on right now.')).toBeInTheDocument()
    expect(screen.queryByText(/Kasa/)).not.toBeInTheDocument()
  })

  it('says when it last read the machine, since this page doesn’t update by itself yet', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: new Date(2026, 10, 30, 14, 5).getTime() })
    serve(async () => json(comet))
    renderAt('/m/M0003')
    await screen.findByRole('heading', { level: 1, name: 'Comet' })
    expect(statusRegion()).toHaveTextContent('As of 2:05 PM')
  })

  it('says it could not load the machine, and Retry tries again', async () => {
    let calls = 0
    serve(async () => {
      calls += 1
      if (calls === 1) throw new TypeError('Failed to fetch')
      return json(comet)
    })
    renderAt('/m/M0003')
    expect(await screen.findByText(/can.t reach juice/i)).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('heading', { level: 1, name: 'Comet' })).toBeInTheDocument()
  })

  it('keeps Machines lit in the bar, and links back up to it', async () => {
    serve(async () => json(comet))
    renderAt('/m/M0003')
    await screen.findByRole('heading', { level: 1, name: 'Comet' })
    const nav = screen.getByRole('navigation', { name: 'Main' })
    expect(within(nav).getByRole('link', { name: 'Machines' })).toHaveAttribute('aria-current', 'page')
    expect(within(nav).getByRole('link', { name: 'Home' })).not.toHaveAttribute('aria-current')
    expect(within(screen.getByRole('main')).getByRole('link', { name: 'Machines' })).toHaveAttribute('href', '/machines')
  })
})
