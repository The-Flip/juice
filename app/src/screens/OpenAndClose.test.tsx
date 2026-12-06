// Turn all on / Turn all off at the bottom of the hub (IA §3 item 5), through
// the real page: the preview, the start, the run from the stream, the summary.
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { BulkOperation, FloorMap, Me, OperationPlan, StreamFrame } from '@/api/schema'
import type { Game } from '@/domain/games'
import { useFloor } from '@/floor/store'
import { controlledStream, json, renderAt } from '@/test-render'

const operator: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }
const viewer: Me = { audience: 'authenticated', capabilities: [], name: 'Sam', email: 'sam@example.org' }
const visitor: Me = { audience: 'anonymous', capabilities: [] }

const whirlwind: Game = {
  asset_id: 'M0021',
  name: 'Whirlwind',
  year: 1990,
  status: 'attract',
  activity: 'attract',
  activity_unknown_because: null,
  relay: 'on',
  draw_watts: 120,
  status_since: '2026-11-30T12:00:00+00:00',
  lock_mode: null,
  lock_message: null,
  locked_since: null,
  pending_command: null,
}

const WHIRLWIND = { asset_id: 'M0021', name: 'Whirlwind' }

/** The room: one place, Whirlwind's. */
const MAP: FloorMap = { columns: 1, rows: 1, places: [{ ...WHIRLWIND, column: 1, row: 1, short_name: null }], version: 'v1', unplaced: [] }
const GORGAR = { asset_id: 'M0006', name: 'Gorgar' }

const allOffPlan: OperationPlan = {
  kind: 'all_off',
  targets: [WHIRLWIND, GORGAR],
  skipped: [{ asset_id: 'M0003', name: 'Monopoly', reason: 'playing' }],
}

function operation(over: Partial<BulkOperation> = {}): BulkOperation {
  return {
    operation_id: 'op1',
    kind: 'all_off',
    state: 'running',
    started_at: new Date().toISOString(),
    started_by: 'dana@example.org',
    targets: allOffPlan.targets,
    current: null,
    switched: [],
    failed: [],
    skipped: allOffPlan.skipped,
    ...over,
  }
}

let seq = 1
const hello = (current: BulkOperation | null = null): StreamFrame => {
  seq = 1
  return { type: 'hello', seq, epoch: 'e1', current_operation: current, current_relabel: null, infrastructure: [] }
}
const frame = (op: BulkOperation): StreamFrame => {
  seq += 1
  return { type: 'operation', seq, operation: op }
}

type Answer = (init?: RequestInit) => Promise<Response>

/** The server: who is looking, the list, the map, the given streams, and these routes (which come first). */
function serve(
  me: Me,
  streams: ReturnType<typeof controlledStream>[],
  routes: Record<string, Answer> = {},
  floorMap: () => Promise<Response> = async () => json(MAP),
) {
  const server = vi.fn<typeof fetch>(async (input, init) => {
    const url = String(input)
    if (url === '/api/v2/me') return json(me)
    const route = routes[`${init?.method ?? 'GET'} ${url}`]
    if (route) return route(init)
    if (url === '/api/v2/machines') return json({ machines: [whirlwind] })
    if (url === '/api/v2/floor-map') return floorMap()
    if (url === '/api/v2/stream') return streams.shift()?.response ?? new Promise<Response>(() => {})
    throw new Error(`unexpected fetch: ${init?.method ?? 'GET'} ${url}`)
  })
  vi.stubGlobal('fetch', server)
  return server
}

async function connect(stream: ReturnType<typeof controlledStream>, current: BulkOperation | null = null) {
  act(() => stream.send(hello(current)))
  await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
}

/** The routes a start from this device needs. */
const startable: Record<string, Answer> = {
  'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan),
  'POST /api/v2/operations': async () => json({ operation: operation() }, 202),
}

/** Turn all off from this device, through the confirmation. */
async function startHere() {
  await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
  const ask = await screen.findByRole('alertdialog', { name: 'Turn all games off?' })
  await userEvent.click(await within(ask).findByRole('button', { name: 'Turn all off' }))
  await section().findByText(/Turning off · 0 of 2/)
}

function section() {
  return within(screen.getByRole('region', { name: 'Open and close' }))
}

beforeEach(() => useFloor.getState().reset())
afterEach(() => vi.unstubAllGlobals())

describe('Open and close, on the hub', () => {
  it('asks first, saying what it will do and which games in play it leaves on, then starts', async () => {
    const stream = controlledStream()
    const server = serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan),
      'POST /api/v2/operations': async () => json({ operation: operation() }, 202),
    })
    renderAt('/')
    await connect(stream)
    // The first test in the file: under load, the page can still be rendering.
    await screen.findByRole('region', { name: 'Open and close' })
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))

    const ask = await screen.findByRole('alertdialog', { name: 'Turn all games off?' })
    expect(ask).toHaveTextContent('Turns off 2 games, one at a time, oldest first.')
    expect(ask).toHaveTextContent('Skips 1 being played.')
    expect(within(ask).getByRole('list', { name: 'Being played, so left on' })).toHaveTextContent('Monopoly')
    await userEvent.click(within(ask).getByRole('button', { name: 'Turn all off' }))

    const start = server.mock.calls.find(([url, init]) => url === '/api/v2/operations' && init?.method === 'POST')
    expect(JSON.parse(String(start?.[1]?.body))).toEqual({ kind: 'all_off' })
    // The 202 is the run, before the stream says anything.
    expect(await section().findByText(/Turning off · 0 of 2 · started by you/)).toBeInTheDocument()
    expect(section().queryByRole('button', { name: 'Turn all off' })).not.toBeInTheDocument()
  })

  it('brings Stop into view once a start is confirmed, but not for a run it only heard of', async () => {
    const scrolled = vi.spyOn(Element.prototype, 'scrollIntoView')
    try {
      const stream = controlledStream()
      serve(operator, [stream], {
        'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan),
        'POST /api/v2/operations': async () => json({ operation: operation() }, 202),
      })
      renderAt('/')
      await connect(stream)
      await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
      const ask = await screen.findByRole('alertdialog', { name: 'Turn all games off?' })
      await userEvent.click(await within(ask).findByRole('button', { name: 'Turn all off' }))

      const stop = await section().findByRole('button', { name: 'Stop' })
      await vi.waitFor(() => expect(scrolled).toHaveBeenCalled())
      expect(scrolled.mock.contexts).toEqual([stop])
      // Centred: at the bottom edge, the bottom bar would cover it.
      expect(scrolled.mock.calls[0]?.[0]).toMatchObject({ block: 'center' })

      // Someone else's next run takes the panel without moving the page.
      act(() => stream.send(frame(operation({ state: 'complete', switched: allOffPlan.targets }))))
      await userEvent.click(await section().findByRole('button', { name: 'Dismiss' }))
      act(() => stream.send(frame(operation({ operation_id: 'op2', started_by: 'lee@example.org' }))))
      expect(await section().findByText(/started by Lee/)).toBeInTheDocument()
      expect(scrolled).toHaveBeenCalledTimes(1)
    } finally {
      scrolled.mockRestore()
    }
  })

  it('starts nothing when the confirmation is cancelled', async () => {
    const stream = controlledStream()
    const server = serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_on': async () => json({ ...allOffPlan, kind: 'all_on', skipped: [] }),
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all on' }))
    const ask = await screen.findByRole('alertdialog', { name: 'Turn all games on?' })
    await within(ask).findByText(/Turns on 2 games/)
    await userEvent.click(within(ask).getByRole('button', { name: 'Cancel' }))
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    expect(server.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(false)
  })

  it('offers no confirm button when there is nothing to switch', async () => {
    const stream = controlledStream()
    serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_on': async () =>
        json({ kind: 'all_on', targets: [], skipped: [{ asset_id: 'M0021', name: 'Whirlwind', reason: 'already_on' }] }),
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all on' }))
    const ask = await screen.findByRole('alertdialog')
    expect(await within(ask).findByText('Nothing to turn on.')).toBeInTheDocument()
    expect(within(ask).queryByRole('button', { name: 'Turn all on' })).not.toBeInTheDocument()
    expect(within(ask).getByRole('button', { name: 'Close' })).toBeInTheDocument()
  })

  it('says when the preview couldn’t be read, and tries again', async () => {
    const stream = controlledStream()
    let answers = 0
    serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_off': async () => {
        answers += 1
        if (answers === 1) throw new TypeError('Failed to fetch')
        return json(allOffPlan)
      },
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
    const ask = await screen.findByRole('alertdialog')
    expect(await within(ask).findByText(/Can’t reach juice/)).toBeInTheDocument()
    expect(within(ask).queryByRole('button', { name: 'Turn all off' })).not.toBeInTheDocument()
    await userEvent.click(within(ask).getByRole('button', { name: 'Try again' }))
    expect(await within(ask).findByText(/Turns off 2 games/)).toBeInTheDocument()
  })

  it('shows a refusal, naming who is already running one', async () => {
    const stream = controlledStream()
    serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan),
      'POST /api/v2/operations': async () =>
        json(
          {
            error: {
              code: 'operation_in_progress',
              message: 'busy',
              detail: { operation: operation({ kind: 'all_on', started_by: 'lee@example.org' }) },
            },
          },
          409,
        ),
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
    const ask = await screen.findByRole('alertdialog')
    await userEvent.click(await within(ask).findByRole('button', { name: 'Turn all off' }))
    expect(await section().findByText('Lee is already turning everything on.')).toBeInTheDocument()
  })

  it('follows a run it started, stops it, and keeps the summary until dismissed', async () => {
    const stream = controlledStream()
    const server = serve(operator, [stream], {
      ...startable,
      'POST /api/v2/operations/op1/cancel': async () => json({ operation: operation({ switched: [WHIRLWIND] }) }),
    })
    renderAt('/')
    await connect(stream)
    await startHere()

    act(() => stream.send(frame(operation({ switched: [WHIRLWIND] }))))
    expect(await section().findByText(/Turning off · 1 of 2/)).toBeInTheDocument()

    await userEvent.click(section().getByRole('button', { name: 'Stop' }))
    expect(server.mock.calls.some(([url, init]) => url === '/api/v2/operations/op1/cancel' && init?.method === 'POST')).toBe(true)
    // juice stops between games: until it has, the run says so and Stop can't be pressed twice.
    expect(await section().findByText('Stopping after this game…')).toBeInTheDocument()
    expect(section().getByRole('button', { name: 'Stop' })).toBeDisabled()
    act(() => stream.send(frame(operation({ state: 'cancelled', switched: [WHIRLWIND] }))))
    expect(await section().findByText('Stopped after 1 of 2. Turned off 1 game.')).toBeInTheDocument()
    // Skipped, and why, with the game linked.
    expect(section().getByRole('link', { name: 'Monopoly' })).toHaveAttribute('href', '/m/M0003')

    await userEvent.click(section().getByRole('button', { name: 'Dismiss' }))
    expect(section().getByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
  })

  it('says plainly when the run ended before Stop reached it', async () => {
    const stream = controlledStream()
    serve(operator, [stream], {
      'POST /api/v2/operations/op1/cancel': async () =>
        json({ error: { code: 'unknown_operation', message: 'no running operation with id op1' } }, 404),
    })
    renderAt('/')
    await connect(stream, operation())
    await userEvent.click(await section().findByRole('button', { name: 'Stop' }))
    expect(await section().findByText('It had already finished.')).toBeInTheDocument()
  })

  it('asks who is looking again when a start finds the session ended', async () => {
    const stream = controlledStream()
    const server = serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan),
      'POST /api/v2/operations': async () => json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401),
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
    await userEvent.click(await within(await screen.findByRole('alertdialog')).findByRole('button', { name: 'Turn all off' }))
    expect(await section().findByText('Your session ended. Sign in again to switch games.')).toBeInTheDocument()
    expect(server.mock.calls.filter(([url]) => url === '/api/v2/me').length).toBeGreaterThan(1)
  })

  it('says the session ended when the preview finds it so, and asks who is looking again', async () => {
    const stream = controlledStream()
    const server = serve(operator, [stream], {
      'GET /api/v2/operations/preview?kind=all_on': async () => json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401),
    })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all on' }))
    const ask = await screen.findByRole('alertdialog')
    expect(await within(ask).findByText('Your session ended. Sign in again to switch games.')).toBeInTheDocument()
    await vi.waitFor(() => expect(server.mock.calls.filter(([url]) => url === '/api/v2/me').length).toBeGreaterThan(1))
  })

  it('doesn’t bring back a confirmation that someone else’s run closed', async () => {
    const stream = controlledStream()
    serve(operator, [stream], { 'GET /api/v2/operations/preview?kind=all_off': async () => json(allOffPlan) })
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
    await screen.findByRole('alertdialog')

    act(() => stream.send(frame(operation({ kind: 'all_on', started_by: 'lee@example.org' }))))
    // While the question is open the page behind it is hidden from the accessibility tree.
    await screen.findByText(/Turning on/)
    await vi.waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    act(() => stream.send(frame(operation({ kind: 'all_on', state: 'complete', switched: [WHIRLWIND, GORGAR] }))))
    expect(await section().findByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
  })

  it('shows nothing of how someone else’s run ended: the buttons come back', async () => {
    const stream = controlledStream()
    serve(operator, [stream])
    renderAt('/')
    await connect(stream, operation({ started_by: 'lee@example.org' }))
    expect(await section().findByText(/started by Lee/)).toBeInTheDocument()

    act(() => stream.send(frame(operation({ started_by: 'lee@example.org', state: 'complete', switched: [WHIRLWIND, GORGAR] }))))
    expect(await section().findByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
    expect(section().queryByText(/Turned off/)).not.toBeInTheDocument()
    expect(section().queryByRole('button', { name: 'Dismiss' })).not.toBeInTheDocument()
  })

  it('keeps its own summary through someone else’s run and a reload, until dismissed', async () => {
    const first = controlledStream()
    serve(operator, [first, controlledStream()], startable)
    const page = renderAt('/')
    await connect(first)
    await startHere()
    act(() => first.send(frame(operation({ state: 'complete', switched: [WHIRLWIND, GORGAR] }))))
    expect(await section().findByText('Turned off 2 games.')).toBeInTheDocument()

    act(() => first.send(frame(operation({ operation_id: 'op2', kind: 'all_on', started_by: 'lee@example.org' }))))
    expect(await section().findByText(/Turning on · 0 of 2 · started by Lee/)).toBeInTheDocument()
    expect(section().getByText('Turned off 2 games.')).toBeInTheDocument()

    // A reload: a new page, and a store that starts again.
    page.unmount()
    useFloor.getState().reset()
    const second = controlledStream()
    serve(operator, [second])
    renderAt('/')
    await connect(second)
    expect(await section().findByText('Turned off 2 games.')).toBeInTheDocument()

    await userEvent.click(section().getByRole('button', { name: 'Dismiss' }))
    expect(section().queryByText('Turned off 2 games.')).not.toBeInTheDocument()
    expect(section().getByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
  })

  it('lists what failed when a run ends', async () => {
    const stream = controlledStream()
    serve(operator, [stream], startable)
    renderAt('/')
    await connect(stream)
    await startHere()
    act(() =>
      stream.send(
        frame(
          operation({
            state: 'complete',
            switched: [GORGAR],
            failed: [{ ...WHIRLWIND, error: 'strip did not answer' }],
          }),
        ),
      ),
    )
    expect(await section().findByText('Turned off 1 game. 1 didn’t turn off.')).toBeInTheDocument()
    expect(section().getByRole('list', { name: 'Didn’t turn off' })).toHaveTextContent('Whirlwind: strip did not answer')
  })

  it('says it lost track when the stream comes back and the run is gone', async () => {
    const first = controlledStream()
    const second = controlledStream()
    serve(operator, [first, second], startable)
    renderAt('/')
    await connect(first)
    await startHere()
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      act(() => first.cut())
      await act(() => vi.advanceTimersByTimeAsync(2_000))
      await connect(second)
    } finally {
      vi.useRealTimers()
    }
    expect(await section().findByText(/Lost track of turning off at 0 of 2/)).toBeInTheDocument()
  })

  it('shows someone who can’t switch games a run, but no buttons and no Stop', async () => {
    const stream = controlledStream()
    serve(viewer, [stream])
    renderAt('/')
    await connect(stream)
    await screen.findByRole('list', { name: 'Floor map' })
    expect(screen.queryByRole('region', { name: 'Open and close' })).not.toBeInTheDocument()

    act(() => stream.send(frame(operation())))
    await screen.findByRole('region', { name: 'Open and close' })
    expect(section().getByText(/Turning off · 0 of 2 · started by Dana/)).toBeInTheDocument()
    expect(section().queryByRole('button', { name: 'Stop' })).not.toBeInTheDocument()
  })

  it('ignores a kept run it can’t read', async () => {
    localStorage.setItem('juice.operation.mine', JSON.stringify({ heard: 'live', operation: { kind: 'all_off' } }))
    useFloor.getState().reset()
    const stream = controlledStream()
    serve(operator, [stream])
    renderAt('/')
    await connect(stream)
    expect(await section().findByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
    expect(section().queryByRole('button', { name: 'Dismiss' })).not.toBeInTheDocument()
  })

  it('shows a visitor nothing', async () => {
    const stream = controlledStream()
    serve(visitor, [stream])
    renderAt('/')
    await connect(stream)
    await screen.findByRole('list', { name: 'Floor map' })
    expect(screen.queryByRole('region', { name: 'Open and close' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Turn all/ })).not.toBeInTheDocument()
  })

  it('is there when the floor map can’t be read', async () => {
    const stream = controlledStream()
    serve(operator, [stream], {}, async () => json({ error: 'internal', message: 'boom' }, 500))
    renderAt('/')
    await connect(stream)
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(await section().findByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
  })

  it('is there when the games can’t be read', async () => {
    const stream = controlledStream()
    serve(operator, [stream], { 'GET /api/v2/machines': async () => json({ error: 'internal', message: 'boom' }, 500) })
    renderAt('/')
    await connect(stream)
    expect(await screen.findByRole('alert')).toBeInTheDocument()
    expect(await section().findByRole('button', { name: 'Turn all off' })).toBeInTheDocument()
  })

  it('keeps a confirmation open while the games and then the map arrive', async () => {
    let games!: (r: Response) => void
    let map!: (r: Response) => void
    const stream = controlledStream()
    serve(
      operator,
      [stream],
      { ...startable, 'GET /api/v2/machines': () => new Promise((resolve) => (games = resolve)) },
      () => new Promise((resolve) => (map = resolve)),
    )
    renderAt('/')
    await connect(stream)
    await userEvent.click(await section().findByRole('button', { name: 'Turn all off' }))
    await screen.findByRole('alertdialog', { name: 'Turn all games off?' })

    await act(async () => games(json({ machines: [whirlwind] })))
    await screen.findByText('Loading the floor…')
    expect(screen.getByRole('alertdialog', { name: 'Turn all games off?' })).toBeInTheDocument()

    await act(async () => map(json(MAP)))
    // Behind the dialog, so hidden from a screen reader until it closes.
    await screen.findByRole('button', { name: /Whirlwind/, hidden: true })
    expect(screen.getByRole('alertdialog', { name: 'Turn all games off?' })).toBeInTheDocument()
  })

  it('is not on Games', async () => {
    const stream = controlledStream()
    serve(operator, [stream])
    renderAt('/games')
    await connect(stream)
    await screen.findByRole('list', { name: 'Games' })
    expect(screen.queryByRole('region', { name: 'Open and close' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Turn all/ })).not.toBeInTheDocument()
  })
})
