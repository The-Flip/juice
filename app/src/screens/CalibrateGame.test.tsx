import { focusManager } from '@tanstack/react-query'
import { act, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CalibrationDetail, CalibrationSession } from '@/api/schema'
import type { Game } from '@/domain/games'
import { json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

const T0 = Date.parse('2026-12-07T18:00:00+00:00')

const KICKER: Game = {
  asset_id: 'M0042',
  name: 'Kicker',
  year: 1975,
  status: 'attract',
  activity: 'attract',
  activity_unknown_because: null,
  relay: 'on',
  draw_watts: 88,
  status_since: null,
  lock_mode: null,
  lock_message: null,
  locked_since: null,
  pending_command: null,
}

function detail(fields: Partial<CalibrationDetail> = {}): CalibrationDetail {
  return {
    asset_id: 'M0042',
    name: 'Kicker',
    metered: true,
    calibrated: true,
    thresholds: { abandoned_max_rsd: 2.5, playing_min_rsd: 12 },
    seconds: { attract: 754, playing: 0, abandoned: 0 },
    session: null,
    segments: [],
    ...fields,
  }
}

function running(label: CalibrationSession['label']): CalibrationSession {
  return { segment_id: 7, label, started_at: new Date(T0).toISOString(), started_by: 'dana@example.org' }
}

type Answer = (url: string, init?: RequestInit) => Promise<Response> | null

/** A server: /me as given, Kicker, and its calibration; `extra` answers first. */
function serve(me: object, calibration: CalibrationDetail = detail(), game: Game = KICKER, extra: Answer = () => null) {
  // As juice does, a read after a change answers with what the change made.
  let current = calibration
  return stubServer(
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      const answer = extra(url, init)
      if (answer) {
        const response = await answer
        if (url.includes('/calibration/session') && response.ok) current = (await response.clone().json()) as CalibrationDetail
        return response
      }
      if (url === '/api/v2/me') return json(me)
      if (url === '/api/v2/machines/M0042') return json(game)
      if (url === '/api/v2/machines/M0042/calibration') return json(current)
      if (url === '/api/v2/calibration') return json({ machines: [] })
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
}

function startButtons() {
  return within(screen.getByRole('group', { name: 'Start collecting data for:' })).getAllByRole('button')
}

afterEach(() => {
  focusManager.setFocused(undefined)
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Calibrate a game', () => {
  it('asks a visitor to sign in, and reads nothing of calibration', async () => {
    const server = serve(visitor)
    renderAt('/calibration/M0042')
    expect(await screen.findByText('Sign in to see calibration.')).toBeInTheDocument()
    expect(server.mock.calls.map(([url]) => String(url))).not.toContain('/api/v2/machines/M0042/calibration')
  })

  it('says it is loading until the game’s calibration arrives', async () => {
    serve(operator, detail(), KICKER, (url) => (url.endsWith('/calibration') ? new Promise(() => {}) : null))
    renderAt('/calibration/M0042')
    expect(await screen.findByText('Loading the game’s calibration…')).toBeInTheDocument()
  })

  it('says when there is no such game on the floor', async () => {
    serve(operator, detail(), KICKER, (url) =>
      url.startsWith('/api/v2/machines/NOPE')
        ? Promise.resolve(json({ error: { code: 'unknown_machine', message: 'no machine with asset id NOPE' } }, 404))
        : null,
    )
    renderAt('/calibration/NOPE')
    expect(await screen.findByRole('heading', { level: 1, name: 'No game NOPE on the floor' })).toBeInTheDocument()
  })

  it('says what went wrong when it can’t be read', async () => {
    serve(operator, detail(), KICKER, (url) => (url.endsWith('/calibration') ? Promise.reject(new TypeError('fetch failed')) : null))
    renderAt('/calibration/M0042')
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
  })

  it('shows what juice thinks the game is doing, its minutes, how it is calibrated, and three ways to start', async () => {
    serve(operator)
    renderAt('/calibration/M0042')
    expect(await screen.findByRole('heading', { level: 1, name: 'Kicker' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Kicker' })).toHaveAttribute('href', '/m/M0042')
    expect(await screen.findByText(/^juice sees it as/)).toHaveTextContent('juice sees it as Attract')
    expect(screen.getByRole('list', { name: 'Minutes held' })).toHaveTextContent('Attract12 minPlaying0 minAbandoned0 min')
    expect(screen.getByText(/wobbles by more than 12%/)).toBeInTheDocument()
    expect(startButtons().map((b) => b.textContent)).toEqual(['Attract', 'Playing', 'Abandoned'])
  })

  it('starts a label, waiting for juice, then shows it running', async () => {
    let answer!: (response: Response) => void
    const server = serve(operator, detail(), KICKER, (url, init) =>
      url.endsWith('/calibration/session') && init?.method === 'PUT' ? new Promise((resolve) => (answer = resolve)) : null,
    )
    renderAt('/calibration/M0042')
    await screen.findByRole('group', { name: 'Start collecting data for:' })
    await userEvent.click(screen.getByRole('button', { name: 'Playing' }))

    const put = server.mock.calls.find(([, init]) => init?.method === 'PUT')
    expect(JSON.parse(String(put?.[1]?.body))).toEqual({ label: 'playing' })
    for (const button of startButtons()) expect(button).toBeDisabled()

    act(() => answer(json(detail({ session: running('playing') }))))
    const region = await screen.findByRole('region', { name: 'Labelling' })
    expect(within(region).getAllByRole('button').map((b) => b.textContent)).toEqual([
      'Stop',
      'Discard',
      'Switch to Attract',
      'Switch to Abandoned',
    ])
  })

  it('ticks the running session’s clock every second', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    vi.setSystemTime(T0 + 3_000)
    serve(operator, detail({ session: running('attract') }))
    renderAt('/calibration/M0042')
    const region = await screen.findByRole('region', { name: 'Labelling' })
    expect(region).toHaveTextContent(/Attract0:0[34]/)
    await act(() => vi.advanceTimersByTimeAsync(2_000))
    expect(region).toHaveTextContent(/Attract0:0[56]/)
  })

  it('stops with a POST, and shows the session the server answers', async () => {
    const server = serve(operator, detail({ session: running('attract') }), KICKER, (url, init) => {
      if (url.endsWith('/calibration/session/stop') && init?.method === 'POST') return Promise.resolve(json(detail()))
      return null
    })
    renderAt('/calibration/M0042')
    const region = await screen.findByRole('region', { name: 'Labelling' })
    await userEvent.click(within(region).getByRole('button', { name: 'Stop' }))
    expect(await screen.findByRole('group', { name: 'Start collecting data for:' })).toBeInTheDocument()
    expect(server.mock.calls.some(([url, init]) => String(url).endsWith('/stop') && init?.method === 'POST')).toBe(true)
  })

  it('discards with a DELETE', async () => {
    const server = serve(operator, detail({ session: running('attract') }), KICKER, (url, init) =>
      url.endsWith('/calibration/session') && init?.method === 'DELETE' ? Promise.resolve(json(detail())) : null,
    )
    renderAt('/calibration/M0042')
    const region = await screen.findByRole('region', { name: 'Labelling' })
    await userEvent.click(within(region).getByRole('button', { name: 'Discard' }))
    expect(await screen.findByRole('group', { name: 'Start collecting data for:' })).toBeInTheDocument()
    expect(server.mock.calls.some(([, init]) => init?.method === 'DELETE')).toBe(true)
  })

  it('says why juice refused, and leaves the buttons to try again', async () => {
    serve(operator, detail(), KICKER, (_url, init) =>
      init?.method === 'PUT'
        ? Promise.resolve(json({ error: { code: 'not_metered', message: 'its outlet has no energy meter' } }, 409))
        : null,
    )
    renderAt('/calibration/M0042')
    await screen.findByRole('group', { name: 'Start collecting data for:' })
    await userEvent.click(screen.getByRole('button', { name: 'Attract' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('juice said: its outlet has no energy meter.')
    for (const button of startButtons()) expect(button).toBeEnabled()
  })

  it('says the session ended when a tap is refused for it, so the shell offers to sign in', async () => {
    localStorage.setItem('juice.signedIn', '1')
    let me: object = operator
    serve({}, detail({ session: running('attract') }), KICKER, (url, init) => {
      if (url === '/api/v2/me') return Promise.resolve(json(me))
      if (url.endsWith('/stop') && init?.method === 'POST') {
        me = visitor
        return Promise.resolve(json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401))
      }
      return null
    })
    renderAt('/calibration/M0042')
    const region = await screen.findByRole('region', { name: 'Labelling' })
    await userEvent.click(within(region).getByRole('button', { name: 'Stop' }))
    expect(await screen.findByText('Your session ended. Sign in again to control games.', {}, { timeout: 3000 })).toBeInTheDocument()
  })

  it('reads the game’s calibration again when juice refuses a stop: another device may have ended it', async () => {
    let calibration = detail({ session: running('attract') })
    serve(operator, detail(), KICKER, (url, init) => {
      if (url === '/api/v2/machines/M0042/calibration') return Promise.resolve(json(calibration))
      if (url.endsWith('/stop') && init?.method === 'POST') {
        calibration = detail()
        return Promise.resolve(json({ error: { code: 'no_session', message: 'no calibration session is running' } }, 409))
      }
      return null
    })
    renderAt('/calibration/M0042')
    const region = await screen.findByRole('region', { name: 'Labelling' })
    await userEvent.click(within(region).getByRole('button', { name: 'Stop' }))
    expect(await screen.findByRole('group', { name: 'Start collecting data for:' })).toBeInTheDocument()
  })

  it('says it is reading the game until its status arrives', async () => {
    serve(operator, detail(), KICKER, (url) => (url === '/api/v2/machines/M0042' ? new Promise(() => {}) : null))
    renderAt('/calibration/M0042')
    expect(await screen.findByText('Loading what juice sees…')).toBeInTheDocument()
  })

  it('says a later read of the game failed, beside the status it last had', async () => {
    let reads = 0
    serve(operator, detail(), KICKER, (url) => {
      if (url !== '/api/v2/machines/M0042') return null
      reads += 1
      return reads === 1 ? Promise.resolve(json(KICKER)) : Promise.reject(new TypeError('fetch failed'))
    })
    renderAt('/calibration/M0042')
    expect(await screen.findByText(/^juice sees it as/)).toBeInTheDocument()
    // Leaving the tab and coming back.
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    await waitFor(() => expect(reads).toBe(2))
    const now = screen.getByRole('region', { name: 'Now' })
    expect(await within(now).findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
    expect(within(now).getByText(/^juice sees it as/)).toHaveTextContent('juice sees it as Attract')
  })

  it('says once that juice can’t be reached when both reads fail', async () => {
    let down = false
    serve(operator, detail(), KICKER, (url) =>
      down && (url === '/api/v2/machines/M0042' || url === '/api/v2/machines/M0042/calibration')
        ? Promise.reject(new TypeError('fetch failed'))
        : null,
    )
    renderAt('/calibration/M0042')
    expect(await screen.findByText(/^juice sees it as/)).toBeInTheDocument()
    down = true
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
    // Both reads have failed by now; still one alert.
    await new Promise((resolve) => setTimeout(resolve, 1500))
    expect(screen.getAllByRole('alert')).toHaveLength(1)
  })

  it('reads the calibration again after a change, so a later one from another device wins', async () => {
    // juice answers the start with Attract running; by the time the screen
    // reads again, someone else has switched it to Playing.
    let reads = 0
    serve(operator, detail(), KICKER, (url, init) => {
      if (url.endsWith('/calibration/session') && init?.method === 'PUT') return Promise.resolve(json(detail({ session: running('attract') })))
      if (url !== '/api/v2/machines/M0042/calibration') return null
      reads += 1
      return Promise.resolve(json(reads === 1 ? detail() : detail({ session: running('playing') })))
    })
    renderAt('/calibration/M0042')
    await screen.findByRole('group', { name: 'Start collecting data for:' })
    await userEvent.click(screen.getByRole('button', { name: 'Attract' }))
    const region = await screen.findByRole('region', { name: 'Labelling' })
    await waitFor(() => expect(region).toHaveTextContent(/^Playing/))
  })

  it('says why juice can’t tell what an uncalibrated game is doing', async () => {
    serve(operator, detail({ calibrated: false, thresholds: null }), { ...KICKER, status: 'powered', activity: null, activity_unknown_because: 'uncalibrated' })
    renderAt('/calibration/M0042')
    // The section is there before the game is read: wait for what it says.
    expect(await screen.findByText('Uncalibrated: play time not measurable')).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Now' })).toHaveTextContent('juice sees it as PoweredUncalibrated: play time not measurable')
  })

  it('says so when the game can’t be read, rather than leave out whether it is counting', async () => {
    serve(operator, detail({ session: running('attract') }), KICKER, (url) =>
      url === '/api/v2/machines/M0042' ? Promise.reject(new TypeError('fetch failed')) : null,
    )
    renderAt('/calibration/M0042')
    expect(await screen.findByText('Can’t tell whether it is counting: juice couldn’t read the game.', {}, { timeout: 3000 })).toBeInTheDocument()
    expect(within(screen.getByRole('region', { name: 'Now' })).getByRole('alert')).toHaveTextContent('Can’t reach juice')
  })

  it('says what went wrong when juice can’t say who is looking', async () => {
    serve(operator, detail(), KICKER, (url) => (url === '/api/v2/me' ? Promise.reject(new TypeError('fetch failed')) : null))
    renderAt('/calibration/M0042')
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
  })

  it('says a running session isn’t counting while the game draws no power', async () => {
    serve(operator, detail({ session: running('attract') }), { ...KICKER, status: 'no_draw', activity: null, draw_watts: 0 })
    renderAt('/calibration/M0042')
    expect(await screen.findByText('Not counting: it isn’t drawing power.')).toBeInTheDocument()
  })

  it('offers nothing to start on a game with no meter', async () => {
    serve(operator, detail({ metered: false, calibrated: false, thresholds: null }))
    renderAt('/calibration/M0042')
    expect(await screen.findByText('It has no meter, so there is nothing to label.')).toBeInTheDocument()
    expect(screen.queryByRole('group', { name: 'Start collecting data for:' })).not.toBeInTheDocument()
    // Not "0 min", which reads as "none yet": it can never have any.
    expect(screen.queryByRole('list', { name: 'Minutes held' })).not.toBeInTheDocument()
  })

  it('lists recent sessions, newest first, each with what became of it, then how long it ran and when', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    vi.setSystemTime(T0 + 12 * 60_000)
    const segments = [
      { segment_id: 2, label: 'playing', started_at: new Date(T0 + 60_000).toISOString(), ended_at: new Date(T0 + 120_000).toISOString(), started_by: 'dana@example.org', seconds: 60, measured: false, discarded: 'cancelled' },
      { segment_id: 1, label: 'attract', started_at: new Date(T0).toISOString(), ended_at: new Date(T0 + 60_000).toISOString(), started_by: 'dana@example.org', seconds: 55, measured: true, discarded: null },
    ] as const
    serve(operator, detail({ segments: [...segments] }))
    renderAt('/calibration/M0042')
    const items = within(await screen.findByRole('list', { name: 'Recent sessions' })).getAllByRole('listitem')
    expect(items.map((item) => item.textContent)).toEqual([
      'PlayingDiscarded1:00 · 11 min ago',
      'AttractKept0:55 · 12 min ago',
    ])
  })
})
