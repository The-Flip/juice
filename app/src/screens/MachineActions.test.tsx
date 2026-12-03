// On, Off and Reboot on a machine's page (IA §4 "Machine" item 2), through the
// real page: the POST, then the command's lifecycle from the stream.
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CommandAccepted, CommandEvent, Machine, Me } from '@/api/schema'
import { controlledStream, json, renderAt } from '@/test-render'

const operator: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }
const viewer: Me = { audience: 'authenticated', capabilities: [], name: 'Sam', email: 'sam@example.org' }
const visitor: Me = { audience: 'anonymous', capabilities: [] }

const whirlwind: Machine = {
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
  pending_command: null,
}

const accepted: CommandAccepted = {
  command_id: 'c1',
  kind: 'turn_off',
  expect: { relay: 'off' },
  timeout_ms: 23_500,
  stream: '/api/v2/stream',
  terminal_phases: ['confirmed', 'failed', 'timed_out', 'refused', 'superseded'],
}

let seq = 1
function frame(over: Partial<CommandEvent>): CommandEvent {
  seq += 1
  return {
    type: 'command',
    seq,
    command_id: 'c1',
    kind: 'turn_off',
    phase: 'accepted',
    attempt: 1,
    plug_id: 21,
    asset_id: 'M0021',
    actor: 'dana@example.org',
    source: 'individual',
    operation_id: null,
    expect: { relay: 'off' },
    issued_at: '2026-11-30T12:30:00+00:00',
    error: null,
    confirmed_by: null,
    timeout_ms: 23_500,
    ...over,
  }
}

/**
 * /me as `me` (then `meLater`, if given), the machine (`machine`, then
 * `machineLater` on every read after the first), two streams the test drives
 * one connection at a time, and POSTs answered by `answer`.
 */
function serve({
  me = operator,
  meLater,
  machine = whirlwind,
  machineLater = machine,
  answer = async () => json(accepted, 202),
}: {
  me?: Me
  meLater?: Me
  machine?: Machine
  machineLater?: Machine
  answer?: () => Promise<Response>
} = {}) {
  seq = 1
  const stream = controlledStream()
  const second = controlledStream()
  const streams = [stream, second]
  const posts: { url: string; body: unknown }[] = []
  let machineReads = 0
  let meReads = 0
  vi.stubGlobal(
    'fetch',
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      if (init?.method === 'POST') {
        posts.push({ url, body: init.body ? JSON.parse(String(init.body)) : undefined })
        return answer()
      }
      if (url === '/api/v2/me') {
        meReads += 1
        return json(meReads > 1 && meLater ? meLater : me)
      }
      if (url === '/api/v2/machines/M0021') {
        machineReads += 1
        return json(machineReads > 1 ? machineLater : machine)
      }
      if (url.startsWith('/api/v2/power-events')) return json({ events: [], next_before: null })
      if (url === '/api/v2/stream') return streams.shift()?.response ?? new Promise<Response>(() => {})
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return { stream, second, posts, machineReads: () => machineReads }
}

async function openPage(stream: ReturnType<typeof controlledStream>) {
  renderAt('/m/M0021')
  await screen.findByRole('heading', { level: 1, name: 'Whirlwind' })
  act(() => stream.send({ type: 'hello', seq: 1, epoch: 'e1', current_operation: null, infrastructure: [] }))
}

function actions() {
  return within(screen.getByRole('region', { name: 'Actions' }))
}

function button(name: 'On' | 'Off' | 'Reboot') {
  return actions().getByRole('button', { name })
}

function line() {
  return actions().getByRole('status')
}

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Machine actions', () => {
  it('shows a visitor no way to switch the machine', async () => {
    const { stream } = serve({ me: visitor })
    await openPage(stream)
    expect(screen.queryByRole('region', { name: 'Actions' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Reboot' })).not.toBeInTheDocument()
  })

  it('tells someone signed in without power control that they can’t', async () => {
    const { stream } = serve({ me: viewer })
    await openPage(stream)
    expect(await screen.findByRole('region', { name: 'Actions' })).toHaveTextContent('Your account can’t switch machines.')
    expect(actions().queryByRole('button')).not.toBeInTheDocument()
  })

  it('puts the buttons between the name and the status', async () => {
    const { stream } = serve()
    await openPage(stream)
    const name = screen.getByRole('heading', { level: 1 })
    const buttons = await screen.findByRole('region', { name: 'Actions' })
    const status = screen.getByRole('region', { name: 'Status' })
    expect(name.compareDocumentPosition(buttons) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(buttons.compareDocumentPosition(status) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it('replaces the buttons with what a lock forbids', async () => {
    const { stream } = serve({ machine: { ...whirlwind, lock_mode: 'on' } })
    await openPage(stream)
    expect(await screen.findByRole('region', { name: 'Actions' })).toHaveTextContent(
      'Locked on: it can’t be turned off or rebooted here.',
    )
    expect(actions().queryByRole('button')).not.toBeInTheDocument()
  })

  it('turns a machine off, following the command until it is confirmed', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { stream, posts } = serve()
    await openPage(stream)
    expect(await screen.findByRole('button', { name: 'On' })).toBeDisabled()

    await userEvent.click(button('Off'))
    expect(posts).toEqual([{ url: '/api/v2/machines/M0021/power', body: { on: false } }])
    expect(await screen.findByText('Turning off…')).toBeInTheDocument()
    for (const name of ['On', 'Off', 'Reboot'] as const) expect(button(name)).toBeDisabled()

    act(() => stream.send(frame({ phase: 'retrying', attempt: 2 })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Turning off… retrying, attempt 2'))
    act(() => stream.send(frame({ phase: 'awaiting_relay', attempt: 2 })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Turning off… waiting for the outlet to confirm'))
    act(() => {
      stream.send({
        type: 'reading_tick',
        seq: ++seq,
        machines: [{ ...whirlwind, status: 'off', activity: null, activity_unknown_because: 'not_drawing', relay: 'off', draw_watts: 0 }],
      })
      stream.send(frame({ phase: 'confirmed', attempt: 2, confirmed_by: 'relay' }))
    })
    await vi.waitFor(() => expect(line()).toHaveTextContent('Turned off'))
    expect(button('On')).toBeEnabled()
    expect(button('Off')).toBeDisabled()

    // The status says it from here on.
    await act(() => vi.advanceTimersByTimeAsync(6_000))
    expect(line()).toBeEmptyDOMElement()
  })

  it('reboots, saying so until it is confirmed', async () => {
    const { stream, posts } = serve({ answer: async () => json({ ...accepted, kind: 'reboot', expect: { relay: 'on' } }, 202) })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Reboot' }))
    expect(posts).toEqual([{ url: '/api/v2/machines/M0021/reboot', body: undefined }])
    expect(await screen.findByText('Rebooting…')).toBeInTheDocument()
    act(() => stream.send(frame({ kind: 'reboot', phase: 'confirmed', confirmed_by: 'relay_cycle' })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Rebooted'))
  })

  it('asks before turning off a machine someone is playing, and does nothing if told not to', async () => {
    const { stream, posts } = serve({ machine: { ...whirlwind, status: 'playing', activity: 'playing' } })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    const dialog = await screen.findByRole('alertdialog', { name: 'Whirlwind is being played' })
    expect(dialog).toHaveTextContent('Turn it off anyway?')
    await userEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    expect(posts).toEqual([])

    await userEvent.click(button('Reboot'))
    const again = await screen.findByRole('alertdialog', { name: 'Whirlwind is being played' })
    expect(again).toHaveTextContent('Reboot it anyway?')
    await userEvent.click(within(again).getByRole('button', { name: 'Reboot' }))
    expect(posts).toEqual([{ url: '/api/v2/machines/M0021/reboot', body: undefined }])
  })

  it('says how a command failed, and lets it be tried again', async () => {
    const { stream } = serve()
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    act(() => stream.send(frame({ phase: 'failed', attempt: 6, error: 'strip did not answer (after 6 attempts)' })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Couldn’t turn off: strip did not answer (after 6 attempts)'))
    expect(button('Off')).toBeEnabled()
  })

  it('gives up on a command the stream never ends, once the server would have', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { stream } = serve()
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await screen.findByText('Turning off…')
    await act(() => vi.advanceTimersByTimeAsync(29_000))
    // It can't say the outlet didn't move: only that it heard no more.
    expect(line()).toHaveTextContent('Lost track of this command. Check the status.')
    expect(button('Off')).toBeEnabled()
  })

  it('says nothing of a command whose end was missed, once a re-read after reconnecting knows better', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    const { stream, second } = serve()
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    act(() => stream.send(frame({ phase: 'awaiting_relay' })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('waiting for the outlet to confirm'))

    // The confirmed frame is lost with the connection; the re-read finds nothing in flight.
    act(() => stream.cut())
    await act(() => vi.advanceTimersByTimeAsync(1_000))
    act(() => second.send({ type: 'hello', seq: 1, epoch: 'e1', current_operation: null, infrastructure: [] }))
    // Re-reads are at least 5 s apart, and the page re-read when it first connected.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    await vi.waitFor(() => expect(line()).toBeEmptyDOMElement())
    await act(() => vi.advanceTimersByTimeAsync(30_000))
    expect(line()).toBeEmptyDOMElement()
  })

  it('says it is sending while the press waits for its answer', async () => {
    const { stream } = serve({ answer: () => new Promise(() => {}) })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Sending…'))
    expect(button('Off')).toBeDisabled()
  })

  it('closes the question when someone else’s command takes the machine first', async () => {
    const { stream, posts } = serve({ machine: { ...whirlwind, status: 'playing', activity: 'playing' } })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await screen.findByRole('alertdialog')
    act(() => stream.send(frame({ kind: 'reboot', actor: 'sam@example.org', phase: 'awaiting_relay' })))
    await vi.waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    expect(posts).toEqual([])
  })

  it('re-reads once connected, so a command that ended before then isn’t left showing', async () => {
    const { stream } = serve({
      machine: {
        ...whirlwind,
        pending_command: { command_id: 'c7', kind: 'turn_on', phase: 'awaiting_relay', attempt: 1, actor: 'sam@example.org' },
      },
      machineLater: whirlwind,
    })
    renderAt('/m/M0021')
    expect(await screen.findByText('Sam is turning this on… waiting for the outlet to confirm')).toBeInTheDocument()
    act(() => stream.send({ type: 'hello', seq: 1, epoch: 'e1', current_operation: null, infrastructure: [] }))
    await vi.waitFor(() => expect(line()).toBeEmptyDOMElement())
    expect(button('Off')).toBeEnabled()
  })

  it('names whoever else is switching the machine', async () => {
    const { stream, machineReads } = serve()
    await openPage(stream)
    await screen.findByRole('button', { name: 'Off' })
    // The re-read the hello asks for, landed: a read newer than the frame
    // would rightly say nothing is under way.
    await vi.waitFor(() => expect(machineReads()).toBe(2))
    await act(async () => {})
    act(() => stream.send(frame({ kind: 'reboot', actor: 'sam@example.org', phase: 'dispatching' })))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Sam is rebooting this…'))
    expect(button('Off')).toBeDisabled()
  })

  it('shows a command already in flight when the page opens', async () => {
    const { stream } = serve({
      machine: {
        ...whirlwind,
        pending_command: { command_id: 'c7', kind: 'turn_on', phase: 'dispatching', attempt: 1, actor: 'sam@example.org' },
      },
    })
    await openPage(stream)
    expect(await screen.findByText('Sam is turning this on…')).toBeInTheDocument()
    expect(button('Reboot')).toBeDisabled()
  })

  it('says who holds a command that is already under way', async () => {
    const { stream } = serve({
      answer: async () =>
        json(
          {
            error: {
              code: 'command_in_flight',
              message: 'a reboot is already in flight for this machine',
              detail: { command: { command_id: 'c9', kind: 'reboot', phase: 'dispatching', actor: 'sam@example.org', attempt: 1 } },
            },
          },
          409,
        ),
    })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Sam is rebooting this.'))
  })

  it('says why the server refused', async () => {
    const { stream } = serve({
      answer: async () => json({ error: { code: 'not_controllable', message: 'the collector is offline' } }, 409),
    })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Couldn’t turn off: the collector is offline'))
    expect(button('Off')).toBeEnabled()
  })

  it('says when the machine was already that way', async () => {
    const { stream } = serve({ answer: async () => json({ ok: true, already: true }) })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await vi.waitFor(() => expect(line()).toHaveTextContent('Already off.'))
  })

  it('says it may not have been sent when juice never answered', async () => {
    const { stream } = serve({ answer: () => Promise.reject(new TypeError('Failed to fetch')) })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    await vi.waitFor(() =>
      expect(line()).toHaveTextContent('Couldn’t reach juice, so it may not have been sent. Check the status.'),
    )
  })

  it('shows the session-ended banner when a press finds the session gone', async () => {
    const { stream } = serve({
      meLater: visitor,
      answer: async () => json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401),
    })
    await openPage(stream)
    await userEvent.click(await screen.findByRole('button', { name: 'Off' }))
    expect(await screen.findByRole('region', { name: 'Session ended' })).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Actions' })).not.toBeInTheDocument()
  })
})
