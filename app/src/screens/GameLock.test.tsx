// Lock and Unlock on a game's page (IA §4 "Game" item 2; api_v2.md §6,
// "Locks"), through the real page: the question, the PUT or DELETE, and the
// game as juice answers it.
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { CommandEvent, Me } from '@/api/schema'
import type { Game } from '@/domain/games'
import { controlledStream, json, renderAt } from '@/test-render'

const operator: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }
const viewer: Me = { audience: 'authenticated', capabilities: [], name: 'Sam', email: 'sam@example.org' }
const visitor: Me = { audience: 'anonymous', capabilities: [] }

const MESSAGE = 'Flipper coil burnt out'

const junkYard: Game = {
  asset_id: 'S0001',
  name: 'Junk Yard',
  year: 1996,
  status: 'off',
  activity: null,
  activity_unknown_because: null,
  relay: 'off',
  draw_watts: 0,
  status_since: '2026-11-30T12:00:00+00:00',
  lock_mode: null,
  lock_message: null,
  locked_since: null,
  pending_command: null,
}

/** Junk Yard locked off by `by` a minute ago, as juice answers it to whoever asks. */
function locked(by: string | undefined, message: string | null = MESSAGE): Game {
  const game: Game = { ...junkYard, lock_mode: 'off', lock_message: message, locked_since: new Date(Date.now() - 60_000).toISOString() }
  return by === undefined ? game : { ...game, locked_by: by }
}

interface Write {
  method: string
  body: unknown
}

/** /me as `me` (then, once a lock is written, `meLater`), the game as `game` (or as it is when read), one stream, and lock writes answered by `answer`. */
function serve({
  me = operator,
  meLater = me,
  game = junkYard,
  answer = async () => json(locked('dana@example.org')),
}: { me?: Me; meLater?: Me; game?: Game | (() => Game | Promise<Game>); answer?: (write: Write) => Promise<Response> } = {}) {
  const stream = controlledStream()
  const writes: Write[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      if (url === '/api/v2/machines/S0001/lock') {
        const write = { method: init?.method ?? 'GET', body: init?.body ? JSON.parse(String(init.body)) : undefined }
        writes.push(write)
        return answer(write)
      }
      // Signed out by the time a write is answered, if `meLater` says so.
      if (url === '/api/v2/me') return json(writes.length > 0 ? meLater : me)
      if (url === '/api/v2/machines/S0001') return json(await (typeof game === 'function' ? game() : game))
      if (url.startsWith('/api/v2/power-events')) return json({ events: [], next_before: null })
      if (url === '/api/v2/infrastructure') return json({ infrastructure: [] })
      if (url === '/api/v2/stream') return stream.response
      throw new Error(`unexpected fetch: ${init?.method ?? 'GET'} ${url}`)
    }),
  )
  return { stream, writes }
}

async function openPage(stream: ReturnType<typeof controlledStream>) {
  renderAt('/m/S0001')
  await screen.findByRole('heading', { level: 1, name: 'Junk Yard' })
  act(() => stream.send({ type: 'hello', seq: 1, epoch: 'e1', current_operation: null, current_relabel: null, infrastructure: [] }))
}

function actions() {
  return within(screen.getByRole('region', { name: 'Actions' }))
}

function status() {
  return screen.getByRole('region', { name: 'Status' })
}

async function askToLock() {
  await userEvent.click(await actions().findByRole('button', { name: 'Lock' }))
  return screen.findByRole('alertdialog', { name: 'Lock Junk Yard off?' })
}

function lockFrame(seq: number, game: Game) {
  const { lock_mode, lock_message, locked_since } = game
  return { type: 'lock', seq, asset_id: 'S0001', lock_mode, lock_message, locked_since } as const
}

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Locking a game', () => {
  it('asks first, with a message for everyone, then locks it the way it is', async () => {
    const { stream, writes } = serve()
    await openPage(stream)
    const ask = await askToLock()
    expect(ask).toHaveTextContent('It stays off until someone unlocks it: On, Reboot and All on leave it alone.')
    const message = within(ask).getByRole('textbox', { name: /Message/ })
    expect(message).toHaveAccessibleDescription(/Everyone who opens this game sees it, signed in or not\. 0 of 200/)
    await userEvent.type(message, MESSAGE)
    expect(ask).toHaveTextContent(`${MESSAGE.length} of 200`)
    await userEvent.click(within(ask).getByRole('button', { name: 'Lock off' }))

    expect(writes).toEqual([{ method: 'PUT', body: { mode: 'off', message: MESSAGE } }])
    await vi.waitFor(() => expect(status()).toHaveTextContent('Locked off'))
    // "just now" or "1 min ago": the page reads the clock every few seconds.
    expect(status()).toHaveTextContent(/Locked off by you · /)
    expect(status()).toHaveTextContent(`“${MESSAGE}”`)
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    // Unlock is all there is to press.
    expect(actions().getAllByRole('button').map((each) => each.textContent)).toEqual(['Unlock'])
  })

  it('sends a blank message as none', async () => {
    const { stream, writes } = serve()
    await openPage(stream)
    const ask = await askToLock()
    await userEvent.type(within(ask).getByRole('textbox', { name: /Message/ }), '   ')
    await userEvent.click(within(ask).getByRole('button', { name: 'Lock off' }))
    expect(writes).toEqual([{ method: 'PUT', body: { mode: 'off', message: null } }])
  })

  it('takes no more than juice keeps', async () => {
    const { stream } = serve()
    await openPage(stream)
    const ask = await askToLock()
    expect(within(ask).getByRole('textbox', { name: /Message/ })).toHaveAttribute('maxlength', '200')
  })

  it('locks nothing when the question is cancelled', async () => {
    const { stream, writes } = serve()
    await openPage(stream)
    const ask = await askToLock()
    await userEvent.click(within(ask).getByRole('button', { name: 'Cancel' }))
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    expect(writes).toEqual([])
  })

  it('locks a game on the way it is on', async () => {
    const { stream, writes } = serve({ game: { ...junkYard, status: 'powered', relay: 'on' } })
    await openPage(stream)
    await userEvent.click(await actions().findByRole('button', { name: 'Lock' }))
    const ask = await screen.findByRole('alertdialog', { name: 'Lock Junk Yard on?' })
    await userEvent.click(within(ask).getByRole('button', { name: 'Lock on' }))
    expect(writes).toEqual([{ method: 'PUT', body: { mode: 'on', message: null } }])
  })

  it('can’t lock a game juice can’t reach', async () => {
    const { stream } = serve({ game: { ...junkYard, status: 'unreachable' } })
    await openPage(stream)
    expect(await actions().findByRole('button', { name: 'Lock' })).toBeDisabled()
  })

  it('closes the question when the game is switched meanwhile', async () => {
    const { stream, writes } = serve()
    await openPage(stream)
    await askToLock()
    act(() => stream.send(commandFrame()))
    await vi.waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    expect(actions().getByRole('button', { name: 'Lock' })).toBeDisabled()
    // And it stays closed once the game is as it was: nobody asked again.
    act(() => stream.send({ ...commandFrame(), seq: 3, phase: 'failed', error: 'strip did not answer' }))
    await vi.waitFor(() => expect(actions().getByRole('button', { name: 'Lock' })).toBeEnabled())
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    expect(writes).toEqual([])
  })

  it('closes the question for good when someone else locks the game meanwhile', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    let now = junkYard
    const { stream, writes } = serve({ game: () => now })
    await openPage(stream)
    await askToLock()
    now = locked('lee@example.org')
    act(() => stream.send(lockFrame(2, now)))
    // Re-reads are at least five seconds apart, and the hello's was the last.
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    expect(await actions().findByRole('button', { name: 'Unlock' })).toBeInTheDocument()
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    // Unlocked again, off as it was: nobody asked again.
    now = junkYard
    act(() => stream.send(lockFrame(3, now)))
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    expect(await actions().findByRole('button', { name: 'Lock' })).toBeEnabled()
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    expect(writes).toEqual([])
  })

  it('isn’t undone by a read of the game that left before it', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    let read: () => Game | Promise<Game> = () => junkYard
    const { stream } = serve({ game: () => read() })
    await openPage(stream)
    const dialog = await askToLock()
    // A re-read under way, which reaches juice before the lock does and answers after it.
    let answerOldRead: (game: Game) => void = () => undefined
    read = () => new Promise((resolve) => (answerOldRead = resolve))
    act(() => stream.send({ type: 'hello', seq: 1, epoch: 'e2', current_operation: null, current_relabel: null, infrastructure: [] }))
    await act(() => vi.advanceTimersByTimeAsync(5_000))
    // Any read from here on reaches juice after the lock.
    read = () => locked('dana@example.org')
    const oldRead = answerOldRead
    await userEvent.click(within(dialog).getByRole('button', { name: 'Lock off' }))
    expect(await actions().findByRole('button', { name: 'Unlock' })).toBeInTheDocument()
    oldRead(junkYard)
    await act(() => vi.advanceTimersByTimeAsync(100))
    expect(status()).toHaveTextContent(/Locked off by you · /)
    expect(actions().getByRole('button', { name: 'Unlock' })).toBeInTheDocument()
  })

  it('says when the game was switched before the lock reached juice', async () => {
    const { stream } = serve({
      answer: async () =>
        json({ error: { code: 'relay_mismatch', message: 'relay is on, not off', detail: { relay: 'on' } } }, 409),
    })
    await openPage(stream)
    await userEvent.click(within(await askToLock()).getByRole('button', { name: 'Lock off' }))
    expect(await actions().findByRole('status')).toHaveTextContent(
      'It’s on now, so it wasn’t locked. Lock it again to keep it on.',
    )
    expect(status()).not.toHaveTextContent('Locked')
  })

  it('shows the session-ended banner when a lock finds the session gone', async () => {
    const { stream } = serve({
      meLater: visitor,
      answer: async () => json({ error: { code: 'unauthenticated', message: 'sign in' } }, 401),
    })
    await openPage(stream)
    await userEvent.click(within(await askToLock()).getByRole('button', { name: 'Lock off' }))
    expect(await screen.findByRole('region', { name: 'Session ended' })).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Actions' })).not.toBeInTheDocument()
  })
})

describe('Unlocking a game', () => {
  it('replaces the buttons with Unlock, which unlocks it at once', async () => {
    const { stream, writes } = serve({ game: locked('lee@example.org'), answer: async () => json(junkYard) })
    await openPage(stream)
    expect(status()).toHaveTextContent(/Locked off by Lee · /)
    await userEvent.click(await actions().findByRole('button', { name: 'Unlock' }))
    expect(writes).toEqual([{ method: 'DELETE', body: undefined }])
    expect(await actions().findByRole('button', { name: 'On' })).toBeEnabled()
    expect(actions().getByRole('button', { name: 'Lock' })).toBeEnabled()
    expect(status()).not.toHaveTextContent('Locked')
  })

  it('says why an unlock was refused, and keeps the lock', async () => {
    const { stream } = serve({
      game: locked('lee@example.org'),
      answer: async () => json({ error: { code: 'internal', message: 'database is locked' } }, 500),
    })
    await openPage(stream)
    await userEvent.click(await actions().findByRole('button', { name: 'Unlock' }))
    expect(await actions().findByRole('status')).toHaveTextContent('Couldn’t unlock this: database is locked')
    expect(actions().getByRole('button', { name: 'Unlock' })).toBeEnabled()
  })
})

describe('A lock, to someone who can’t change it', () => {
  it('shows a visitor which way, when and why, but not who, and nothing to press', async () => {
    const { stream } = serve({ me: visitor, game: locked(undefined) })
    await openPage(stream)
    await vi.waitFor(() => expect(status()).toHaveTextContent(`“${MESSAGE}”`))
    expect(status()).toHaveTextContent(/Locked off · /)
    expect(status()).not.toHaveTextContent('Locked off by')
    expect(screen.queryByRole('button', { name: 'Unlock' })).not.toBeInTheDocument()
  })

  it('shows someone without power control who locked it, and no Unlock', async () => {
    const { stream } = serve({ me: viewer, game: locked('dana@example.org', null) })
    await openPage(stream)
    expect(await screen.findByRole('region', { name: 'Actions' })).toHaveTextContent('Your account can’t switch games.')
    expect(status()).toHaveTextContent(/Locked off by Dana · /)
    expect(status()).not.toHaveTextContent('“')
  })
})

function commandFrame(): CommandEvent {
  return {
    type: 'command',
    seq: 2,
    command_id: 'c1',
    kind: 'turn_on',
    phase: 'dispatching',
    attempt: 1,
    plug_id: 1,
    asset_id: 'S0001',
    actor: 'lee@example.org',
    source: 'individual',
    operation_id: null,
    expect: { relay: 'on' },
    issued_at: new Date().toISOString(),
    error: null,
    confirmed_by: null,
    timeout_ms: 23_500,
  }
}
