// Who did what recently on a game's page (IA §4 "Game" item 3), through
// the real page: the audit log read, and read again when a command ends.
import { act, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CommandEvent, Me, PowerEvent, PowerEventList, Relabel, RelabelFrame } from '@/api/schema'
import type { Game } from '@/domain/games'
import { controlledStream, json, renderAt } from '@/test-render'

const operator: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }
const viewer: Me = { audience: 'authenticated', capabilities: [], name: 'Sam', email: 'sam@example.org' }
const visitor: Me = { audience: 'anonymous', capabilities: [] }

const NOW = Date.parse('2026-11-30T20:30:00Z')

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

function event(over: Partial<PowerEvent>): PowerEvent {
  return {
    event_id: 1,
    ts: new Date(NOW - 2 * 60_000).toISOString(),
    action: 'turn_off',
    source: 'individual',
    result: 'ok',
    actor: 'sam@example.org',
    error: null,
    operation_id: null,
    machine: { name: 'Whirlwind', asset_id: 'M0021' },
    plug_id: 21,
    lock_mode: null,
    message: null,
    ...over,
  }
}

function ended(over: Partial<CommandEvent>): CommandEvent {
  return {
    type: 'command',
    seq: 2,
    command_id: 'c1',
    kind: 'turn_on',
    phase: 'confirmed',
    attempt: 1,
    plug_id: 21,
    asset_id: 'M0021',
    actor: 'dana@example.org',
    source: 'individual',
    operation_id: null,
    expect: { relay: 'on' },
    issued_at: '2026-11-30T20:30:00+00:00',
    error: null,
    confirmed_by: null,
    timeout_ms: 23_500,
    ...over,
  }
}

/** /me as `me`, the game, a stream the test drives, and each audit-log read answered by `events` in turn. */
function serve({ me = operator, events = [async () => json(page([event({})]))] }: { me?: Me; events?: (() => Promise<Response>)[] } = {}) {
  const stream = controlledStream()
  const reads: string[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn<typeof fetch>(async (input) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(me)
      if (url === '/api/v2/machines/M0021') return json(whirlwind)
      if (url.startsWith('/api/v2/power-events')) {
        reads.push(url)
        const answer = events[Math.min(reads.length, events.length) - 1]
        if (!answer) throw new Error('no answer for the audit log')
        return answer()
      }
      if (url === '/api/v2/stream') return stream.response
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return { stream, reads }
}

function relabel({ seq, state }: { seq: number; state: Relabel['state'] }): RelabelFrame {
  return {
    type: 'relabel',
    seq,
    relabel: {
      relabel_id: 'r1',
      kind: 'free',
      state,
      asset_id: 'M0021',
      name: 'Whirlwind',
      plug_id: 21,
      shortened: false,
      started_at: '2026-11-30T20:30:00+00:00',
      started_by: 'dana@example.org',
      writes: [
        {
          plug_id: 21,
          device_id: 'D1',
          outlet: 3,
          before: 'Whirlwind - M0021',
          after: 'Unused',
          action: 'unassign',
          phase: state === 'failed' ? 'failed' : 'pending',
          error: state === 'failed' ? 'the strip did not answer' : null,
        },
      ],
    },
  }
}

function page(events: PowerEvent[]): PowerEventList {
  return { events, next_before: null }
}

async function openPage(stream: ReturnType<typeof controlledStream>) {
  renderAt('/m/M0021')
  await screen.findByRole('heading', { level: 1, name: 'Whirlwind' })
  act(() => stream.send({ type: 'hello', seq: 1, epoch: 'e1', current_operation: null, current_relabel: null, infrastructure: [] }))
}

function recently() {
  return screen.getByRole('region', { name: 'Recently' })
}

async function entries() {
  const items = await within(await screen.findByRole('region', { name: 'Recently' })).findAllByRole('listitem')
  return items.map((item) => item.textContent)
}

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Who did what recently', () => {
  it('isn’t shown to a visitor, and isn’t asked for', async () => {
    const { stream, reads } = serve({ me: visitor })
    await openPage(stream)
    await screen.findByRole('region', { name: 'Status' })
    expect(screen.queryByRole('region', { name: 'Recently' })).not.toBeInTheDocument()
    expect(reads).toEqual([])
  })

  it('lists what was done to this game, newest first, with when', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true, now: NOW })
    const { stream, reads } = serve({
      events: [
        async () =>
          json(
            page([
              event({ event_id: 3, actor: 'dana@example.org', action: 'turn_on' }),
              event({ event_id: 2, source: 'reboot', action: 'turn_on', ts: new Date(NOW - 40 * 60_000).toISOString() }),
              event({ event_id: 1, source: 'reboot', action: 'turn_off', ts: new Date(NOW - 40 * 60_000 - 5_000).toISOString() }),
            ]),
          ),
      ],
    })
    await openPage(stream)
    expect(await entries()).toEqual(['You turned this on2 min ago', 'Sam rebooted this40 min ago'])
    expect(reads[0]).toBe('/api/v2/power-events?asset_id=M0021&limit=10')
  })

  it('is shown to someone signed in without power control', async () => {
    const { stream } = serve({ me: viewer })
    await openPage(stream)
    expect(await entries()).toEqual([expect.stringContaining('You turned this off')])
  })

  it('says so when nothing has been done to the game', async () => {
    const { stream } = serve({ events: [async () => json(page([]))] })
    await openPage(stream)
    expect(await within(await screen.findByRole('region', { name: 'Recently' })).findByText('Nothing switched yet.')).toBeInTheDocument()
  })

  it('says so when the audit log can’t be read, and the rest of the page stays', async () => {
    const { stream } = serve({ events: [async () => json({ error: { code: 'internal', message: 'database is locked' } }, 500)] })
    await openPage(stream)
    expect(await within(await screen.findByRole('region', { name: 'Recently' })).findByText(/Couldn’t load who did what/)).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Status' })).toHaveTextContent('Attract')
  })

  it('keeps what it last read when reading again fails, and says it may be out of date', async () => {
    const { stream } = serve({
      events: [async () => json(page([event({})])), async () => json({ error: { code: 'internal', message: 'database is locked' } }, 500)],
    })
    await openPage(stream)
    await entries()
    await new Promise((resolve) => setTimeout(resolve, 20))
    act(() => stream.send(ended({ seq: 2 })))
    expect(await within(recently()).findByText(/Couldn’t load who did what recently: database is locked/)).toBeInTheDocument()
    expect(within(recently()).getAllByRole('listitem')[0]).toHaveTextContent('Sam turned this off')
  })

  it('reads the audit log again when a command on this game ends, and not before', async () => {
    const { stream, reads } = serve({
      events: [async () => json(page([event({})])), async () => json(page([event({ event_id: 2, actor: 'dana@example.org', action: 'turn_on' }), event({})]))],
    })
    await openPage(stream)
    await entries()
    // The re-read the hello asks for, settled.
    await new Promise((resolve) => setTimeout(resolve, 20))
    const before = reads.length

    act(() => stream.send(ended({ seq: 2, phase: 'dispatching' })))
    act(() => stream.send(ended({ seq: 3, asset_id: 'M0099' })))
    await new Promise((resolve) => setTimeout(resolve, 20))
    expect(reads).toHaveLength(before)

    act(() => stream.send(ended({ seq: 4 })))
    await waitFor(() => expect(within(recently()).getAllByRole('listitem')[0]).toHaveTextContent('You turned this on'))
    expect(reads).toHaveLength(before + 1)
  })
  it('reads the audit log again when a label change on this game ends, failed or not', async () => {
    const failed = event({ event_id: 2, action: 'unassign', result: 'error', actor: 'dana@example.org', error: 'the strip did not answer', message: 'Unused' })
    const { stream, reads } = serve({
      events: [async () => json(page([event({})])), async () => json(page([failed, event({})]))],
    })
    await openPage(stream)
    await entries()
    await new Promise((resolve) => setTimeout(resolve, 20))
    const before = reads.length

    // Still running: nothing written yet that a re-read would find.
    act(() => stream.send(relabel({ seq: 2, state: 'running' })))
    await new Promise((resolve) => setTimeout(resolve, 20))
    expect(reads).toHaveLength(before)

    // Failed: no `assignments` follows a write that failed, so this is the only word of it.
    act(() => stream.send(relabel({ seq: 3, state: 'failed' })))
    await waitFor(() =>
      expect(within(recently()).getAllByRole('listitem')[0]).toHaveTextContent('You couldn’t take this off its outlet: the strip did not answer'),
    )
    expect(reads).toHaveLength(before + 1)
  })
})
