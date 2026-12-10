import { focusManager } from '@tanstack/react-query'
import { act, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CalibrationRow, StreamFrame } from '@/api/schema'
import { controlledStream, json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }
const viewer = { audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@example.org' }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

const T0 = Date.parse('2026-12-07T18:00:00+00:00')

function row(name: string, fields: Partial<CalibrationRow> = {}): CalibrationRow {
  return {
    asset_id: `M-${name}`,
    name,
    metered: true,
    calibrated: true,
    seconds: { attract: 0, playing: 0, abandoned: 0 },
    session: null,
    ...fields,
  }
}

const ADD_A_BALL = row('Add-A-Ball', { seconds: { attract: 754, playing: 30, abandoned: 0 } })
const DUCK = row('Duck Locker', { metered: false, calibrated: false })
const LIGHTNING = row('Lightning', { calibrated: false })

/** A server: /me as given, the calibration list; `extra` answers anything else. */
function serve(me: object, extra: (url: string) => Promise<Response> | null = () => null) {
  return stubServer(
    vi.fn<typeof fetch>(async (input) => {
      const url = String(input)
      const answer = extra(url)
      if (answer) return answer
      if (url === '/api/v2/me') return json(me)
      if (url === '/api/v2/calibration') return json({ machines: [ADD_A_BALL, DUCK, LIGHTNING] })
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
}

function cells(name: string) {
  const table = screen.getByRole('table', { name: 'Calibration data' })
  return within(within(table).getByRole('row', { name: new RegExp(`^${name}`) }))
    .getAllByRole('cell')
    .map((cell) => cell.textContent)
}

afterEach(() => {
  focusManager.setFocused(undefined)
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Calibration', () => {
  it('asks a visitor to sign in, and reads nothing', async () => {
    const server = serve(visitor)
    renderAt('/calibration')
    expect(await screen.findByText('Sign in to see calibration.')).toBeInTheDocument()
    expect(server.mock.calls.map(([url]) => String(url))).not.toContain('/api/v2/calibration')
  })

  it('tells someone signed in who can’t control power that it isn’t theirs, and reads nothing', async () => {
    const server = serve(viewer)
    renderAt('/calibration')
    expect(await screen.findByText('Calibration is for those who can control power.')).toBeInTheDocument()
    expect(server.mock.calls.map(([url]) => String(url))).not.toContain('/api/v2/calibration')
  })

  it('says it is loading until the list arrives', async () => {
    serve(operator, (url) => (url === '/api/v2/calibration' ? new Promise(() => {}) : null))
    renderAt('/calibration')
    expect(await screen.findByText('Loading calibration…')).toBeInTheDocument()
  })

  it('says what went wrong when the list can’t be read', async () => {
    serve(operator, (url) => (url === '/api/v2/calibration' ? Promise.reject(new TypeError('fetch failed')) : null))
    renderAt('/calibration')
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
  })

  it('says a refresh failed even when the list it has is empty', async () => {
    let reads = 0
    serve(operator, (url) => {
      if (url !== '/api/v2/calibration') return null
      reads += 1
      return reads === 1 ? Promise.resolve(json({ machines: [] })) : Promise.reject(new TypeError('fetch failed'))
    })
    renderAt('/calibration')
    expect(await screen.findByText('No games are on the floor.')).toBeInTheDocument()
    act(() => {
      focusManager.setFocused(false)
      focusManager.setFocused(true)
    })
    expect(await screen.findByRole('alert', {}, { timeout: 3000 })).toHaveTextContent('Can’t reach juice')
    expect(screen.getByText('No games are on the floor.')).toBeInTheDocument()
  })

  it('says when no game is on the floor', async () => {
    serve(operator, (url) => (url === '/api/v2/calibration' ? Promise.resolve(json({ machines: [] })) : null))
    renderAt('/calibration')
    expect(await screen.findByText('No games are on the floor.')).toBeInTheDocument()
  })

  it('lists each game with its minutes by label, and what stands in the way of labelling it', async () => {
    serve(operator)
    renderAt('/calibration')
    await screen.findByRole('table', { name: 'Calibration data' })
    expect(within(screen.getByRole('table')).getAllByRole('columnheader').map((h) => h.textContent)).toEqual([
      'Game',
      'Attract',
      'Playing',
      'Abandoned',
    ])
    expect(cells('Add-A-Ball')).toEqual(['Add-A-Ball', '12', '<1', '0'])
    expect(cells('Duck Locker')).toEqual(['Duck LockerNo meter', '–', '–', '–'])
    expect(cells('Lightning')).toEqual(['LightningUncalibrated', '0', '0', '0'])
  })

  it('lists the games still missing a label first, then the rest, each by name', async () => {
    const done = row('Aztec', { seconds: { attract: 600, playing: 600, abandoned: 600 } })
    serve(operator, (url) => (url === '/api/v2/calibration' ? Promise.resolve(json({ machines: [ADD_A_BALL, done, DUCK, LIGHTNING] })) : null))
    renderAt('/calibration')
    const table = await screen.findByRole('table', { name: 'Calibration data' })
    expect(within(table).getAllByRole('link').map((link) => link.textContent)).toEqual(['Add-A-Ball', 'Lightning', 'Aztec', 'Duck Locker'])
  })

  it('opens each game’s calibration from its whole row, one with no meter too', async () => {
    serve(operator)
    renderAt('/calibration')
    const table = await screen.findByRole('table', { name: 'Calibration data' })
    expect(within(table).getAllByRole('link').map((link) => [link.textContent, link.getAttribute('href')])).toEqual([
      ['Add-A-Ball', '/calibration/M-Add-A-Ball'],
      ['Lightning', '/calibration/M-Lightning'],
      ['Duck Locker', '/calibration/M-Duck Locker'],
    ])
  })

  it('ticks a running session’s clock every second', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    vi.setSystemTime(T0)
    const running = row('Add-A-Ball', {
      session: { segment_id: 1, label: 'playing', started_at: new Date(T0).toISOString(), started_by: 'dana@example.org' },
    })
    serve(operator, (url) => (url === '/api/v2/calibration' ? Promise.resolve(json({ machines: [running] })) : null))
    renderAt('/calibration')
    expect(await screen.findByText('Playing for 0:00')).toBeInTheDocument()
    await act(() => vi.advanceTimersByTimeAsync(2_000))
    expect(screen.getByText(/^Playing for 0:0[23]$/)).toBeInTheDocument()
  })

  it('reads the list again when the stream says a session changed', async () => {
    const stream = controlledStream()
    let machines = [ADD_A_BALL]
    let reads = 0
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>(async (input) => {
        const url = String(input)
        if (url === '/api/v2/me') return json(operator)
        if (url === '/api/v2/calibration') {
          reads += 1
          return json({ machines })
        }
        if (url === '/api/v2/infrastructure') return json({ infrastructure: [] })
        if (url === '/api/v2/machines') return json({ machines: [] })
        if (url === '/api/v2/stream') return stream.response
        throw new Error(`unexpected fetch: ${url}`)
      }),
    )
    renderAt('/calibration')
    await screen.findByRole('table', { name: 'Calibration data' })
    const hello: StreamFrame = { type: 'hello', seq: 1, epoch: 'e1', current_operation: null, current_relabel: null, infrastructure: [] }
    act(() => stream.send(hello))
    // Every hello re-reads what the screen shows: let that one land first, so
    // only the calibration frame can bring the change.
    await vi.waitFor(() => expect(reads).toBe(2), { timeout: 3000 })

    machines = [
      row('Add-A-Ball', {
        session: { segment_id: 2, label: 'attract', started_at: new Date().toISOString(), started_by: 'dana@example.org' },
      }),
    ]
    act(() => stream.send({ type: 'calibration', seq: 2, asset_id: 'M-Add-A-Ball' }))
    expect(await screen.findByText(/^Attract for 0:0\d$/)).toBeInTheDocument()
  })
})
