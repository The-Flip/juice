import { describe, expect, it } from 'vitest'
import type { Game } from '@/domain/games'
import { ApiError } from '@/api/client'
import { lockNote, lockNotice, lockQuestion, lockRefusalText, type LockChange } from './locks'

const now = new Date(2026, 11, 4, 15, 0).getTime()
const minutesAgo = (minutes: number) => new Date(now - minutes * 60_000).toISOString()

const game: Game = {
  asset_id: 'S0001',
  name: 'Junk Yard',
  year: 1996,
  status: 'off',
  activity: null,
  activity_unknown_because: null,
  relay: 'off',
  draw_watts: 0,
  status_since: minutesAgo(90),
  lock_mode: 'off',
  lock_message: 'Flipper coil burnt out',
  locked_by: 'dana@example.org',
  locked_since: minutesAgo(2),
  pending_command: null,
}

describe('lockNote', () => {
  it('is nothing for a game that isn’t locked', () => {
    expect(lockNote({ ...game, lock_mode: null }, null, now)).toBeNull()
  })

  it('says which way, who and when, and why', () => {
    expect(lockNote(game, 'lee@example.org', now)).toEqual({
      text: 'Locked off by Dana · 2 min ago',
      message: 'Flipper coil burnt out',
    })
    expect(lockNote({ ...game, lock_mode: 'on' }, 'lee@example.org', now)?.text).toBe('Locked on by Dana · 2 min ago')
  })

  it('says you to the person who locked it, and juice for its own', () => {
    expect(lockNote(game, 'dana@example.org', now)?.text).toBe('Locked off by you · 2 min ago')
    expect(lockNote({ ...game, locked_by: 'system' }, 'lee@example.org', now)?.text).toBe('Locked off by juice · 2 min ago')
  })

  it('says only when to a visitor, who isn’t told who', () => {
    const { locked_by: _, ...seen } = game
    expect(lockNote(seen, null, now)).toEqual({ text: 'Locked off · 2 min ago', message: 'Flipper coil burnt out' })
  })

  it('names no one to a visitor even when the game was read while signed in', () => {
    expect(lockNote(game, null, now)?.text).toBe('Locked off · 2 min ago')
  })

  it('says what it knows of a lock from before juice kept who and when', () => {
    expect(lockNote({ ...game, locked_by: null, locked_since: null, lock_message: null }, 'lee@example.org', now)).toEqual({
      text: 'Locked off',
      message: null,
    })
  })
})

describe('lockQuestion', () => {
  it('asks to pin the game the way it is, and says what that leaves alone', () => {
    expect(lockQuestion('Junk Yard', 'off')).toEqual({
      title: 'Lock Junk Yard off?',
      explain: 'It stays off until someone unlocks it: On, Reboot and All on leave it alone.',
      confirm: 'Lock off',
    })
    expect(lockQuestion('Junk Yard', 'on')).toEqual({
      title: 'Lock Junk Yard on?',
      explain: 'It stays on until someone unlocks it: Off, Reboot and All off leave it alone.',
      confirm: 'Lock on',
    })
  })
})

describe('lockRefusalText', () => {
  const mismatch = (relay: 'on' | 'off' | null) => new ApiError(409, 'relay_mismatch', 'relay is on, not off', { relay })

  it('says the game was switched meanwhile, and what locking it again would do', () => {
    expect(lockRefusalText(mismatch('on'), 'lock')).toBe('It’s on now, so it wasn’t locked. Lock it again to keep it on.')
    expect(lockRefusalText(mismatch('off'), 'lock')).toBe('It’s off now, so it wasn’t locked. Lock it again to keep it off.')
  })

  it('says juice has no reading to lock it by', () => {
    expect(lockRefusalText(mismatch(null), 'lock')).toBe('juice has no reading of its outlet now, so it wasn’t locked.')
  })

  it('names who is switching it', () => {
    const error = new ApiError(409, 'command_in_flight', 'a command is in flight', {
      command: { command_id: 'c1', kind: 'turn_off', phase: 'dispatching', attempt: 1, actor: 'lee@example.org' },
    })
    expect(lockRefusalText(error, 'lock')).toBe('Lee is turning this off.')
  })

  it('says an ended session and a refused account as a press does', () => {
    expect(lockRefusalText(new ApiError(401, 'unauthenticated', 'sign in'), 'unlock')).toBe(
      'Your session ended. Sign in again to switch games.',
    )
    expect(lockRefusalText(new ApiError(403, 'forbidden', 'no'), 'lock')).toBe('Your account can’t switch games.')
  })

  it('passes on any other answer from juice', () => {
    expect(lockRefusalText(new ApiError(400, 'bad_request', 'message is longer than 200 characters'), 'lock')).toBe(
      'Couldn’t lock this: message is longer than 200 characters',
    )
    expect(lockRefusalText(new ApiError(500, 'internal', 'database is locked'), 'unlock')).toBe(
      'Couldn’t unlock this: database is locked',
    )
  })

  it('says to check when juice may not have heard', () => {
    expect(lockRefusalText(new TypeError('Failed to fetch'), 'lock')).toBe(
      'Couldn’t reach juice, so it may not have been locked. Check the status.',
    )
    expect(lockRefusalText(new DOMException('slow', 'TimeoutError'), 'unlock')).toBe(
      'No answer from juice, so it may not have been unlocked. Check the status.',
    )
  })
})

describe('lockNotice', () => {
  const change = (over: Partial<LockChange>): LockChange => ({ change: 'lock', at: now - 1_000, answer: 'done', ...over }) as LockChange

  it('says nothing while waiting, or once done: the lock above says it', () => {
    expect(lockNotice(change({ answer: 'waiting' }), now)).toBeNull()
    expect(lockNotice(change({ answer: 'done' }), now)).toBeNull()
    expect(lockNotice(null, now)).toBeNull()
  })

  it('says why it was refused, for a minute', () => {
    const refused = change({ answer: 'refused', error: new ApiError(409, 'relay_mismatch', 'x', { relay: 'on' }) })
    expect(lockNotice(refused, now)).toEqual({
      text: 'It’s on now, so it wasn’t locked. Lock it again to keep it on.',
      tone: 'problem',
      at: now - 1_000,
    })
    expect(lockNotice({ ...refused, at: now - 61_000 }, now)).toBeNull()
  })
})
