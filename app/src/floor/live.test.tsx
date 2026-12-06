import { act, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap, StreamFrame, Unreachable } from '@/api/schema'
import type { Game } from '@/domain/games'
import { outletKey } from '@/domain/commands'
import { useFloor } from '@/floor/store'
import { controlledStream, json, renderAt } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }

const whirlwind: Game = {
  asset_id: 'M0021',
  name: 'Whirlwind',
  year: null,
  status: 'attract',
  activity: 'attract',
  activity_unknown_because: null,
  relay: 'on',
  draw_watts: 100,
  status_since: '2026-11-30T12:00:00+00:00',
  lock_mode: null,
  lock_message: null,
  locked_since: null,
  pending_command: null,
}

const hello: StreamFrame = { type: 'hello', seq: 1, epoch: 'e1', current_operation: null, current_relabel: null, infrastructure: [] }

const offTick: StreamFrame = {
  type: 'reading_tick',
  seq: 2,
  machines: [{ ...whirlwind, status: 'off', activity: null, activity_unknown_because: 'not_drawing', relay: 'off', draw_watts: 0 }],
}

/** /me as a visitor, the list, and the given streams one connection at a time. */
function serve(
  streams: ReturnType<typeof controlledStream>[],
  games: () => Promise<Response> = async () => json({ machines: [whirlwind] }),
) {
  const gamesReads = vi.fn<() => Promise<Response>>(games)
  const infrastructureReads = vi.fn<() => Promise<Response>>(async () => json({ infrastructure: unreachableNow }))
  const floorMapReads = vi.fn<(init?: RequestInit) => Promise<Response>>(async () => json(floorMap(2, 1)))
  const connections = { count: 0 }
  vi.stubGlobal(
    'fetch',
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(visitor)
      if (url === '/api/v2/machines') return gamesReads()
      if (url === '/api/v2/machines/M0021') return json(whirlwind)
      if (url === '/api/v2/infrastructure') return infrastructureReads()
      if (url === '/api/v2/floor-map') return floorMapReads(init)
      if (url === '/api/v2/stream') {
        connections.count += 1
        return streams.shift()?.response ?? new Promise<Response>(() => {})
      }
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return { gamesReads, connections, infrastructureReads, floorMapReads }
}

/** A 2 × 2 room with Whirlwind at the given column and row. */
function floorMap(column: number, row: number): FloorMap {
  return {
    columns: 2,
    rows: 2,
    places: [{ asset_id: 'M0021', column, row, name: 'Whirlwind', short_name: null }],
    version: `v-${column}-${row}`,
    unplaced: [],
  }
}

/** Where Whirlwind's tile stands, "column,row", as the grid places it. */
function whirlwindSpot() {
  const style = screen.getByRole('button', { name: /Whirlwind/ }).closest('li')?.style
  return `${style?.gridColumn},${style?.gridRow}`
}

/** What `GET /api/v2/infrastructure` answers. */
let unreachableNow: Unreachable[] = []

function whirlwindRow() {
  return within(screen.getByRole('list', { name: 'Games' }))
    .getAllByRole('listitem')
    .find((item) => item.textContent?.includes('Whirlwind'))
}

/** Says hello, and lets the re-read every new connection makes land. */
async function connect(stream: ReturnType<typeof controlledStream>, greeting: StreamFrame = hello) {
  act(() => stream.send(greeting))
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
}

function notLive() {
  return screen.queryByText('Not live — reconnecting…')
}

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('the live floor', () => {
  it('changes a row when a tick says the game changed', async () => {
    const stream = controlledStream()
    serve([stream])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    expect(whirlwindRow()).toHaveTextContent('Attract')

    await connect(stream)
    act(() => stream.send(offTick))
    await vi.waitFor(() => expect(whirlwindRow()).toHaveTextContent('Off'))
  })

  it('reads the list again when a game is locked or unlocked, since a lock is no tick', async () => {
    const stream = controlledStream()
    const { gamesReads } = serve([stream])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    await connect(stream)
    vi.useFakeTimers({ shouldAdvanceTime: true })
    gamesReads.mockImplementation(async () => json({ machines: [{ ...whirlwind, lock_mode: 'on', lock_message: 'Tournament' }] }))
    act(() =>
      stream.send({
        type: 'lock',
        seq: 2,
        asset_id: 'M0021',
        lock_mode: 'on',
        lock_message: 'Tournament',
        locked_since: '2026-11-30T12:00:00+00:00',
      }),
    )
    // Re-reads are at least five seconds apart, and the hello's was the last.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(whirlwindRow()).toHaveTextContent('Locked on'))
  })

  it('reads the floor map again when the stream says someone saved it', async () => {
    const stream = controlledStream()
    const { floorMapReads } = serve([stream])
    renderAt('/')
    await screen.findByRole('button', { name: /Whirlwind/ })
    expect(whirlwindSpot()).toBe('2,1')
    await connect(stream)

    floorMapReads.mockImplementation(async () => json(floorMap(1, 2)))
    act(() => stream.send({ type: 'floor_map', seq: 2, version: 'v-1-2' }))
    await vi.waitFor(() => expect(whirlwindSpot()).toBe('1,2'))
  })

  it('doesn’t read the floor map again for a save it already holds', async () => {
    const stream = controlledStream()
    const { floorMapReads } = serve([stream])
    renderAt('/')
    await screen.findByRole('button', { name: /Whirlwind/ })
    await connect(stream)
    const reads = floorMapReads.mock.calls.length

    act(() => stream.send({ type: 'floor_map', seq: 2, version: 'v-2-1' }))
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(floorMapReads.mock.calls.length).toBe(reads)
  })

  it('doesn’t keep the first read of the map when the stream connects while it is on its way', async () => {
    const stream = controlledStream()
    const { floorMapReads } = serve([stream])
    let answerFirstRead!: () => void
    floorMapReads.mockImplementationOnce(
      () => new Promise((resolve) => (answerFirstRead = () => resolve(json(floorMap(2, 1))))),
    )
    renderAt('/')
    await vi.waitFor(() => expect(floorMapReads).toHaveBeenCalledTimes(1))

    // A save made before the stream connected sends no frame; the hello says
    // only that one may have been missed, and the first read began before it.
    floorMapReads.mockImplementation(async () => json(floorMap(1, 2)))
    act(() => stream.send(hello))
    await vi.waitFor(() => expect(whirlwindSpot()).toBe('1,2'))
    act(() => answerFirstRead())
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(whirlwindSpot()).toBe('1,2')
  })

  it('reads the map saved last, not one a slower read brings back after it', async () => {
    const stream = controlledStream()
    const { floorMapReads } = serve([stream])
    renderAt('/')
    await screen.findByRole('button', { name: /Whirlwind/ })
    await connect(stream)
    expect(whirlwindSpot()).toBe('2,1')

    // Moved to A2, and the read of that is slow; then moved to A1 before it answers.
    let answerSlowRead!: () => void
    let slowRead: RequestInit | undefined
    floorMapReads.mockImplementationOnce((init) => {
      slowRead = init
      return new Promise((resolve) => (answerSlowRead = () => resolve(json(floorMap(1, 2)))))
    })
    act(() => stream.send({ type: 'floor_map', seq: 2, version: 'v-1-2' }))
    await vi.waitFor(() => expect(answerSlowRead).toBeDefined())
    floorMapReads.mockImplementation(async () => json(floorMap(1, 1)))
    act(() => stream.send({ type: 'floor_map', seq: 3, version: 'v-1-1' }))
    await vi.waitFor(() => expect(whirlwindSpot()).toBe('1,1'))
    // The slow read is given up: its request is aborted, and its answer is dropped.
    expect(slowRead?.signal?.aborted).toBe(true)
    act(() => answerSlowRead())
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(whirlwindSpot()).toBe('1,1')
  })

  it('reads the floor map again on reconnecting, for a save made while the stream was down', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const first = controlledStream()
    const second = controlledStream()
    const { floorMapReads } = serve([first, second])
    renderAt('/')
    await screen.findByRole('button', { name: /Whirlwind/ })
    act(() => first.send(hello))
    await act(() => vi.advanceTimersByTimeAsync(20))

    act(() => first.cut())
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    // Saved elsewhere while this tablet's connection was gone: no frame reaches it.
    floorMapReads.mockImplementation(async () => json(floorMap(1, 2)))
    act(() => second.send(hello))
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(whirlwindSpot()).toBe('1,2'))
  })

  it('reads the floor map again after missing frames, since one may have been a save', async () => {
    const stream = controlledStream()
    const { floorMapReads } = serve([stream])
    renderAt('/')
    await screen.findByRole('button', { name: /Whirlwind/ })
    await connect(stream)
    vi.useFakeTimers({ shouldAdvanceTime: true })

    floorMapReads.mockImplementation(async () => json(floorMap(1, 2)))
    // Seq 2, the save, never arrived.
    act(() => stream.send({ ...offTick, seq: 3 }))
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(whirlwindSpot()).toBe('1,2'))
  })

  it('keeps what juice can’t reach: from hello, then from each change', async () => {
    const stream = controlledStream()
    serve([stream])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    const strip: Unreachable = { device_id: 'D1', name: 'Row 2', kind: 'unreachable_device', since: null, affects: ['M0021'] }
    // The hello's re-read (every hello re-reads) says the same as the hello.
    unreachableNow = [strip]
    await connect(stream, { ...hello, infrastructure: [strip] })
    expect(useFloor.getState().unreachable).toEqual([strip])
    unreachableNow = []
    act(() => stream.send({ type: 'infrastructure', seq: 2, infrastructure: [] }))
    await vi.waitFor(() => expect(useFloor.getState().unreachable).toEqual([]))
  })

  it('keeps a change the stream sent while the re-read was on its way, over the older read', async () => {
    const stream = controlledStream()
    const { infrastructureReads } = serve([stream])
    const strip: Unreachable = { device_id: 'D1', name: 'Row 2', kind: 'unreachable_device', since: null, affects: ['M0021'] }
    let answer!: () => void
    // The hello's re-read is answered late, with the strip still down.
    infrastructureReads.mockImplementationOnce(
      () => new Promise((resolve) => (answer = () => resolve(json({ infrastructure: [strip] })))),
    )
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => stream.send({ ...hello, infrastructure: [strip] }))
    await vi.waitFor(() => expect(infrastructureReads).toHaveBeenCalled())
    // Meanwhile the strip came back.
    act(() => stream.send({ type: 'infrastructure', seq: 2, infrastructure: [] }))
    await vi.waitFor(() => expect(useFloor.getState().unreachable).toEqual([]))
    await act(async () => answer())
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(useFloor.getState().unreachable).toEqual([])
  })

  it('reads what juice can’t reach again after missing frames, since one may have said it changed', async () => {
    const stream = controlledStream()
    serve([stream])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    await connect(stream)
    const strip: Unreachable = { device_id: 'D1', name: 'Row 2', kind: 'unreachable_device', since: null, affects: ['M0021'] }
    unreachableNow = [strip]
    vi.useFakeTimers({ shouldAdvanceTime: true })
    // seq 2 to 4 never arrived.
    act(() => stream.send({ ...offTick, seq: 5 }))
    // Re-reads are at least five seconds apart, and the hello's was the last.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(useFloor.getState().unreachable).toEqual([strip]))
    unreachableNow = []
  })

  it('re-reads once connected, for what changed before the stream was following', async () => {
    const stream = controlledStream()
    const { gamesReads } = serve([stream])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    expect(gamesReads).toHaveBeenCalledTimes(1)
    act(() => stream.send(hello))
    await vi.waitFor(() => expect(gamesReads).toHaveBeenCalledTimes(2))
  })

  it('doesn’t ask again about a game juice has said doesn’t exist', async () => {
    const stream = controlledStream()
    const reads = vi.fn<() => Promise<Response>>(async () =>
      json({ error: { code: 'unknown_machine', message: 'no machine with asset id NOPE' } }, 404),
    )
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>(async (input) => {
        const url = String(input)
        if (url === '/api/v2/me') return json(visitor)
        if (url === '/api/v2/machines/NOPE') return reads()
        if (url === '/api/v2/stream') return stream.response
        throw new Error(`unexpected fetch: ${url}`)
      }),
    )
    renderAt('/m/NOPE')
    await screen.findByRole('heading', { level: 1, name: 'No game NOPE' })
    await connect(stream)
    expect(reads).toHaveBeenCalledTimes(1)
  })

  it('says it is not live when the stream drops, then reconnects and re-reads the list', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const first = controlledStream()
    const second = controlledStream()
    const { gamesReads } = serve([first, second])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => first.send(hello))
    expect(notLive()).not.toBeInTheDocument()

    act(() => first.cut())
    await vi.waitFor(() => expect(notLive()).toBeInTheDocument())

    await act(() => vi.advanceTimersByTimeAsync(1_000))
    const readsBefore = gamesReads.mock.calls.length
    act(() => second.send(hello))
    await vi.waitFor(() => expect(notLive()).not.toBeInTheDocument())
    // At least 5 s after the re-read the first connection made.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(gamesReads.mock.calls.length).toBeGreaterThan(readsBefore))
  })

  it('gives up on the connection the moment the device goes offline, and retries when it is back', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const first = controlledStream()
    const second = controlledStream()
    const { connections } = serve([first, second])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => first.send(hello))

    act(() => {
      window.dispatchEvent(new Event('offline'))
    })
    await vi.waitFor(() => expect(notLive()).toBeInTheDocument())
    expect(connections.count).toBe(1)
    // Back online: straight away, well inside the first backoff of a second.
    act(() => {
      window.dispatchEvent(new Event('online'))
    })
    await vi.waitFor(() => expect(connections.count).toBe(2), { timeout: 200 })
    act(() => second.send(hello))
    await vi.waitFor(() => expect(notLive()).not.toBeInTheDocument())
  })

  it('reconnects when the stream goes silent for longer than two missed heartbeats', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const first = controlledStream()
    const second = controlledStream()
    serve([first, second])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => first.send(hello))

    await act(() => vi.advanceTimersByTimeAsync(36_000))
    expect(notLive()).toBeInTheDocument()
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    act(() => second.send(hello))
    await vi.waitFor(() => expect(notLive()).not.toBeInTheDocument())
  })

  it('backs off on a server that says hello and then drops the connection at once', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: false })
    const streams = [controlledStream(), controlledStream(), controlledStream(), controlledStream()]
    const { connections } = serve([...streams])
    renderAt('/games')
    await vi.waitFor(() => expect(connections.count).toBe(1))
    const helloThenDrop = async (stream: ReturnType<typeof controlledStream>) => {
      act(() => {
        stream.send(hello)
        stream.cut()
      })
      await act(() => vi.advanceTimersByTimeAsync(0))
    }
    await helloThenDrop(streams[0]!)
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    expect(connections.count).toBe(2)
    await helloThenDrop(streams[1]!)
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    expect(connections.count).toBe(2) // waits 2 s this time, not 1
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    expect(connections.count).toBe(3)
  })

  it('keeps what the stream said when re-reading the list fails', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const first = controlledStream()
    const second = controlledStream()
    let reads = 0
    serve([first, second], async () => {
      reads += 1
      return reads === 1 ? json({ machines: [whirlwind] }) : json({ error: { code: 'internal', message: 'boom' } }, 500)
    })
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => {
      first.send(hello)
      first.send(offTick)
    })
    await vi.waitFor(() => expect(whirlwindRow()).toHaveTextContent('Off'))
    act(() => first.cut())
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    act(() => second.send(hello))
    await vi.waitFor(() => expect(reads).toBe(2))
    await act(() => vi.advanceTimersByTimeAsync(10))
    expect(whirlwindRow()).toHaveTextContent('Off')
  })

  it('re-reads the list when the stream first connects only after failing', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const second = controlledStream()
    const failing = { response: Promise.reject(new TypeError('Failed to fetch')) }
    failing.response.catch(() => {})
    const { gamesReads } = serve([failing as unknown as ReturnType<typeof controlledStream>, second])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    const readsBefore = gamesReads.mock.calls.length
    act(() => second.send(hello))
    await vi.waitFor(() => expect(gamesReads.mock.calls.length).toBeGreaterThan(readsBefore))
  })

  it('checks the connection at once when the page comes back into view after a long sleep', async () => {
    const first = controlledStream()
    serve([first])
    renderAt('/games')
    await screen.findByRole('list', { name: 'Games' })
    act(() => first.send(hello))
    // A phone asleep: no timers ran, but the clock moved on.
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(Date.now() + 40_000)
    act(() => {
      document.dispatchEvent(new Event('visibilitychange'))
    })
    await vi.waitFor(() => expect(notLive()).toBeInTheDocument())
  })

  it('says how old a game’s page is once the stream drops: as of its last tick', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: new Date(2026, 10, 30, 10, 2).getTime() })
    const first = controlledStream()
    serve([first])
    renderAt('/m/M0021')
    const status = await screen.findByRole('region', { name: 'Status' })
    await connect(first)
    vi.setSystemTime(new Date(2026, 10, 30, 14, 30))
    act(() => first.send(offTick))
    await vi.waitFor(() => expect(status).toHaveTextContent('Off'))
    expect(status).not.toHaveTextContent(/As of/)

    act(() => first.cut())
    await vi.waitFor(() => expect(status).toHaveTextContent('As of 2:30 PM'))
  })
})

describe('the wiring, live', () => {
  const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }
  const strip = (name: string) => ({
    device_id: 'D1',
    name,
    named: true,
    kasa_name: null,
    status: 'reachable',
    since: null,
    circuit_id: null,
    sort_order: null,
    draw_watts: 0,
    unmeasured_outlets: 0,
    outlets: [],
  })

  function serveStrips(stream: ReturnType<typeof controlledStream>) {
    const stripReads = vi.fn<() => Promise<Response>>(async () => json({ strips: [strip('Row 1')] }))
    const gamesReads = vi.fn<() => Promise<Response>>(async () => json({ machines: [whirlwind] }))
    vi.stubGlobal(
      'fetch',
      vi.fn<typeof fetch>(async (input) => {
        const url = String(input)
        if (url === '/api/v2/me') return json(operator)
        if (url === '/api/v2/strips') return stripReads()
        if (url === '/api/v2/machines') return gamesReads()
        if (url === '/api/v2/floor-map') return json(floorMap(1, 1))
        if (url === '/api/v2/infrastructure') return json({ infrastructure: [] })
        if (url === '/api/v2/stream') return stream.response
        throw new Error(`unexpected fetch: ${url}`)
      }),
    )
    return { stripReads, gamesReads }
  }

  it('reads the strips again when one is renamed', async () => {
    const stream = controlledStream()
    const { stripReads } = serveStrips(stream)
    renderAt('/outlets')
    await screen.findByText('Row 1')
    await connect(stream)

    stripReads.mockImplementation(async () => json({ strips: [strip('Art row')] }))
    act(() => stream.send({ type: 'strip', seq: 2, device_id: 'D1' }))
    expect(await screen.findByText('Art row')).toBeInTheDocument()
  })

  it('reads the games again when a strip is renamed, since a game says which strip it is on', async () => {
    const stream = controlledStream()
    const { gamesReads } = serveStrips(stream)
    renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 1, name: 'Row 1' })
    await connect(stream)
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const games = gamesReads.mock.calls.length

    act(() => stream.send({ type: 'strip', seq: 2, device_id: 'D1' }))
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(gamesReads.mock.calls.length).toBeGreaterThan(games))
  })

  it('doesn’t keep the first read of the strips when the stream connects while it is on its way', async () => {
    const stream = controlledStream()
    const { stripReads } = serveStrips(stream)
    let answerFirstRead!: () => void
    stripReads.mockImplementationOnce(() => new Promise((resolve) => (answerFirstRead = () => resolve(json({ strips: [strip('Row 1')] })))))
    renderAt('/outlets')
    await vi.waitFor(() => expect(stripReads).toHaveBeenCalledTimes(1))

    // A rename made before the stream connected sends no frame; the hello says
    // only that one may have been missed, and the first read began before it.
    stripReads.mockImplementation(async () => json({ strips: [strip('Art row')] }))
    act(() => stream.send(hello))
    expect(await screen.findByText('Art row')).toBeInTheDocument()
    act(() => answerFirstRead())
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(screen.getByText('Art row')).toBeInTheDocument()
  })

  const outletCommand = (seq: number, phase: 'awaiting_relay' | 'confirmed'): StreamFrame => ({
    type: 'command',
    seq,
    command_id: 'c9',
    kind: 'turn_off',
    phase,
    attempt: 1,
    actor: 'dana@example.org',
    error: null,
    asset_id: null,
    plug_id: 7,
    operation_id: null,
    source: 'individual',
    issued_at: '2026-12-05T12:00:00+00:00',
    confirmed_by: null,
    expect: { relay: 'off' },
    timeout_ms: 23_500,
  })

  it('keeps word of a command on an outlet with no game, under the outlet', async () => {
    const stream = controlledStream()
    serveStrips(stream)
    renderAt('/outlets')
    await screen.findByText('Row 1')
    await connect(stream)

    act(() => stream.send(outletCommand(2, 'awaiting_relay')))
    await vi.waitFor(() => {
      const heard = useFloor.getState().commands[outletKey(7)]
      expect(heard?.seen === 'command' && heard.command.phase).toBe('awaiting_relay')
    })
  })

  it('doesn’t bring back a command the stream confirmed when its 202 comes late', async () => {
    vi.useFakeTimers()
    const floor = useFloor.getState()
    const frame = outletCommand(2, 'confirmed')
    if (frame.type !== 'command') throw new Error('a command frame')
    floor.takeCommand(frame)
    // "Turned off" goes after five seconds; then the press's answer arrives.
    vi.advanceTimersByTime(5_000)
    floor.takeAccepted(outletKey(7), {
      command_id: 'c9',
      kind: 'turn_off',
      expect: { relay: 'off' },
      timeout_ms: 23_500,
      stream: '/api/v2/stream',
      terminal_phases: ['confirmed', 'failed', 'timed_out', 'refused', 'superseded'],
    }, 'dana@example.org')
    expect(useFloor.getState().commands[outletKey(7)]?.seen).toBe('dismissed')
  })

  it('reads the strips again when a command on an outlet with no game ends: it has no ticks', async () => {
    const stream = controlledStream()
    const { stripReads } = serveStrips(stream)
    renderAt('/outlets')
    await screen.findByText('Row 1')
    await connect(stream)

    act(() => stream.send(outletCommand(2, 'awaiting_relay')))
    const reads = stripReads.mock.calls.length
    stripReads.mockImplementation(async () => json({ strips: [strip('Switched')] }))
    act(() => stream.send(outletCommand(3, 'confirmed')))
    expect(await screen.findByText('Switched')).toBeInTheDocument()
    expect(stripReads.mock.calls.length).toBe(reads + 1)
  })

  it('reads a strip and the games again when a game moves outlets', async () => {
    const stream = controlledStream()
    const { stripReads, gamesReads } = serveStrips(stream)
    renderAt('/outlets/D1')
    await screen.findByRole('heading', { level: 1, name: 'Row 1' })
    await connect(stream)
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const games = gamesReads.mock.calls.length

    stripReads.mockImplementation(async () => json({ strips: [strip('Moved')] }))
    act(() => stream.send({ type: 'assignments', seq: 2 }))
    expect(await screen.findByRole('heading', { level: 1, name: 'Moved' })).toBeInTheDocument()
    // A game's strip and outlet come from the game reads; re-reads are at least five seconds apart.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(gamesReads.mock.calls.length).toBeGreaterThan(games))
  })
})
