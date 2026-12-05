import { describe, expect, it } from 'vitest'
import type { Game } from '@/domain/games'
import { ApiError } from '@/api/client'
import type { Session } from './session'
import {
  isBeingSwitched,
  askFirstText,
  asksFirst,
  commandKey,
  commandLine,
  currentCommand,
  gameActions,
  heardCommand,
  outletActions,
  outletKey,
  newerNotice,
  NOT_ALLOWED_TEXT,
  notAllowedText,
  refusalText,
  pressNotice,
  isSending,
  type Press,
  shownLine,
  type TrackedCommand,
} from './commands'

const game: Game = {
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

const operator: Session = { kind: 'signed_in', name: 'Dana', actor: 'dana@example.org', canControlPower: true }

function command(over: Partial<TrackedCommand> = {}): TrackedCommand {
  return {
    command_id: 'c1',
    kind: 'turn_off',
    phase: 'accepted',
    attempt: 1,
    actor: 'dana@example.org',
    error: null,
    heardAt: 1_000,
    ...over,
  }
}

describe('gameActions', () => {
  it('shows nothing to a visitor, or once a session has ended', () => {
    expect(gameActions(game, null, { kind: 'visitor' })).toEqual({ kind: 'hidden' })
    expect(gameActions(game, null, { kind: 'ended' })).toEqual({ kind: 'hidden' })
  })

  it('says so to someone signed in without power control', () => {
    const sam: Session = { kind: 'signed_in', name: 'Sam', actor: 's@x', canControlPower: false }
    expect(gameActions(game, null, sam)).toEqual({ kind: 'not_allowed' })
  })

  it('says which way a locked game is locked, with no buttons', () => {
    expect(gameActions({ ...game, lock_mode: 'on' }, null, operator)).toEqual({ kind: 'locked', mode: 'on' })
    expect(gameActions({ ...game, lock_mode: 'off' }, null, operator)).toEqual({ kind: 'locked', mode: 'off' })
  })

  it('greys out On while the outlet is on, and would lock it on', () => {
    expect(gameActions(game, null, operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: false, turn_off: true, reboot: true },
      lockAs: 'on',
    })
  })

  it('greys out Off and Reboot while the outlet is off, and would lock it off', () => {
    expect(gameActions({ ...game, relay: 'off' }, null, operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: true, turn_off: false, reboot: false },
      lockAs: 'off',
    })
  })

  it('leaves all three to try when juice can’t tell whether the outlet is on, but can’t lock it', () => {
    expect(gameActions({ ...game, relay: null }, null, operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: true, turn_off: true, reboot: true },
      lockAs: null,
    })
  })

  it('can’t lock a game juice can’t reach: the relay it last saw may not be the relay now', () => {
    expect(gameActions({ ...game, status: 'unreachable' }, null, operator)).toMatchObject({ lockAs: null })
  })

  it('greys out all four while a command is under way, and not once it has ended', () => {
    const none = { turn_on: false, turn_off: false, reboot: false }
    for (const phase of ['accepted', 'dispatching', 'retrying', 'awaiting_relay'] as const) {
      expect(gameActions(game, command({ phase }), operator)).toEqual({ kind: 'buttons', enabled: none, lockAs: null })
    }
    expect(gameActions(game, command({ phase: 'failed' }), operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: false, turn_off: true, reboot: true },
      lockAs: 'on',
    })
  })
})

describe('outletActions', () => {
  const open = { relay: 'on' as const }

  it('shows nothing to a visitor, and says so to someone without power control', () => {
    expect(outletActions(open, null, { kind: 'visitor' })).toEqual({ kind: 'hidden' })
    expect(outletActions(open, null, { kind: 'ended' })).toEqual({ kind: 'hidden' })
    const sam: Session = { kind: 'signed_in', name: 'Sam', actor: 's@x', canControlPower: false }
    expect(outletActions(open, null, sam)).toEqual({ kind: 'not_allowed' })
  })

  it('offers On and Off, greying the one that would change nothing', () => {
    expect(outletActions(open, null, operator)).toEqual({ kind: 'buttons', enabled: { turn_on: false, turn_off: true } })
    expect(outletActions({ relay: 'off' }, null, operator)).toEqual({ kind: 'buttons', enabled: { turn_on: true, turn_off: false } })
  })

  it('offers both when juice does not know which way the relay is', () => {
    expect(outletActions({ relay: null }, null, operator)).toEqual({ kind: 'buttons', enabled: { turn_on: true, turn_off: true } })
  })

  it('greys both while a command is under way, and not once it has ended', () => {
    expect(outletActions(open, command({ phase: 'awaiting_relay' }), operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: false, turn_off: false },
    })
    expect(outletActions(open, command({ phase: 'failed' }), operator)).toEqual({
      kind: 'buttons',
      enabled: { turn_on: false, turn_off: true },
    })
  })
})

describe('commandKey', () => {
  it('files a command under its game, or under its outlet when it has none', () => {
    expect(commandKey({ asset_id: 'M0021', plug_id: 4 })).toBe('M0021')
    expect(commandKey({ asset_id: null, plug_id: 4 })).toBe(outletKey(4))
  })

  it('never files an outlet where a game could be', () => {
    expect(outletKey(4)).not.toMatch(/^[A-Z]\d+$/)
    expect(outletKey(4)).not.toBe(outletKey(40))
  })
})

describe('heardCommand', () => {
  it('is the command heard, or nothing once it was put away', () => {
    const heard = command()
    expect(heardCommand({ seen: 'command', command: heard })).toBe(heard)
    expect(heardCommand({ seen: 'dismissed', at: 5, commandId: null })).toBeNull()
    expect(heardCommand(null)).toBeNull()
  })
})

describe('isBeingSwitched', () => {
  it('is a command still under way', () => {
    for (const phase of ['accepted', 'dispatching', 'retrying', 'awaiting_relay'] as const) {
      expect(isBeingSwitched(command({ phase }))).toBe(true)
    }
  })

  it('is not one that has ended, however it did, nor no command at all', () => {
    for (const phase of ['confirmed', 'failed', 'timed_out', 'refused', 'superseded', 'lost'] as const) {
      expect(isBeingSwitched(command({ phase }))).toBe(false)
    }
    expect(isBeingSwitched(null)).toBe(false)
  })
})

describe('asksFirst', () => {
  it('asks before turning off or rebooting a game being played', () => {
    const playing = { ...game, status: 'playing', activity: 'playing' } as const
    expect(asksFirst(playing, 'turn_off')).toBe(true)
    expect(asksFirst(playing, 'reboot')).toBe(true)
    expect(asksFirst(playing, 'turn_on')).toBe(false)
  })

  it('doesn’t ask otherwise', () => {
    expect(asksFirst(game, 'turn_off')).toBe(false)
    expect(asksFirst({ ...game, status: 'abandoned' }, 'reboot')).toBe(false)
  })
})

describe('commandLine', () => {
  const me = 'dana@example.org'

  it('says what your command is doing, stage by stage', () => {
    expect(commandLine(command({ phase: 'accepted' }), me)).toEqual({ tone: 'progress', text: 'Turning off…' })
    expect(commandLine(command({ phase: 'dispatching', kind: 'turn_on' }), me)).toEqual({ tone: 'progress', text: 'Turning on…' })
    expect(commandLine(command({ phase: 'retrying', attempt: 3, kind: 'reboot' }), me)).toEqual({
      tone: 'progress',
      text: 'Rebooting… retrying, attempt 3',
    })
    expect(commandLine(command({ phase: 'awaiting_relay' }), me)).toEqual({
      tone: 'progress',
      text: 'Turning off… waiting for the outlet to confirm',
    })
  })

  it('says how it ended', () => {
    expect(commandLine(command({ phase: 'confirmed' }), me)).toEqual({ tone: 'done', text: 'Turned off' })
    expect(commandLine(command({ phase: 'confirmed', kind: 'turn_on' }), me)).toEqual({ tone: 'done', text: 'Turned on' })
    expect(commandLine(command({ phase: 'confirmed', kind: 'reboot' }), me)).toEqual({ tone: 'done', text: 'Rebooted' })
    expect(commandLine(command({ phase: 'failed', error: 'strip did not answer (after 6 attempts)' }), me)).toEqual({
      tone: 'problem',
      text: 'Couldn’t turn off: strip did not answer (after 6 attempts)',
    })
    expect(commandLine(command({ phase: 'timed_out' }), me)).toEqual({
      tone: 'problem',
      text: 'The outlet never confirmed. Check the status before trying again.',
    })
    expect(commandLine(command({ phase: 'refused', kind: 'reboot', error: 'machine was locked during reboot' }), me)).toEqual({
      tone: 'problem',
      text: 'Couldn’t reboot: machine was locked during reboot',
    })
    expect(commandLine(command({ phase: 'superseded' }), me)).toEqual({ tone: 'problem', text: 'Overtaken by a later command.' })
  })

  it('says when this page lost track of a command, without claiming how it ended', () => {
    expect(commandLine(command({ phase: 'lost' }), me)).toEqual({
      tone: 'problem',
      text: 'Lost track of this command. Check the status.',
    })
  })

  it('names whoever else is switching the game', () => {
    const sam = command({ actor: 'sam@example.org', kind: 'reboot' })
    expect(commandLine(sam, me)).toEqual({ tone: 'progress', text: 'Sam is rebooting this…' })
    expect(commandLine({ ...sam, phase: 'retrying', attempt: 2 }, me)).toEqual({
      tone: 'progress',
      text: 'Sam is rebooting this… retrying, attempt 2',
    })
    expect(commandLine({ ...sam, phase: 'confirmed' }, me)).toEqual({ tone: 'done', text: 'Sam rebooted this' })
    expect(commandLine({ ...sam, phase: 'failed', error: 'boom' }, me)).toEqual({
      tone: 'problem',
      text: 'Sam couldn’t reboot this: boom',
    })
    expect(commandLine({ ...sam, phase: 'refused', error: null }, me)).toEqual({ tone: 'problem', text: 'Sam couldn’t reboot this.' })
    expect(commandLine({ ...sam, phase: 'timed_out' }, me)).toEqual({
      tone: 'problem',
      text: 'The outlet never confirmed Sam’s reboot. Check the status.',
    })
    expect(commandLine({ ...sam, phase: 'superseded' }, me)).toEqual({
      tone: 'problem',
      text: 'Sam’s reboot was overtaken by a later command.',
    })
    expect(commandLine(command({ actor: null }), me)).toEqual({ tone: 'progress', text: 'Someone is turning this off…' })
  })
})

function seen(command: TrackedCommand) {
  return { seen: 'command', command } as const
}

describe('currentCommand', () => {
  const pending = { command_id: 'c1', kind: 'turn_off', phase: 'accepted', attempt: 1, actor: 'dana@example.org' } as const

  it('is what the stream said, when it said it after the read', () => {
    const heard = command({ phase: 'awaiting_relay', heardAt: 2_000 })
    expect(currentCommand({ ...game, pending_command: null }, 1_000, seen(heard))).toBe(heard)
  })

  it('is what the read says is in flight, when nothing was heard since', () => {
    expect(currentCommand({ ...game, pending_command: pending }, 1_000, null)).toEqual(
      command({ phase: 'accepted', heardAt: 1_000 }),
    )
  })

  it('drops a command the stream left under way once a later read says nothing is', () => {
    const stuck = command({ phase: 'awaiting_relay', heardAt: 1_000 })
    expect(currentCommand(game, 2_000, seen(stuck))).toBeNull()
  })

  it('keeps how a command ended, even after a later read', () => {
    const failed = command({ phase: 'failed', error: 'boom', heardAt: 1_000 })
    expect(currentCommand(game, 2_000, seen(failed))).toBe(failed)
  })

  it('keeps the stream’s fuller word on the command a later read still has in flight', () => {
    const retrying = command({ phase: 'retrying', attempt: 3, heardAt: 1_000 })
    expect(currentCommand({ ...game, pending_command: pending }, 2_000, seen(retrying))).toBe(retrying)
  })

  it('shows nothing once dismissed, even what an older read had in flight', () => {
    expect(currentCommand({ ...game, pending_command: pending }, 1_000, { seen: 'dismissed', at: 2_000, commandId: null })).toBeNull()
  })

  it('shows what a read after a dismissal has in flight', () => {
    expect(currentCommand({ ...game, pending_command: pending }, 3_000, { seen: 'dismissed', at: 2_000, commandId: null })).toEqual(
      command({ heardAt: 3_000 }),
    )
  })

  it('drops lost track of a command once a read after its last word says nothing is in flight', () => {
    const lost = command({ phase: 'lost', heardAt: 1_000 })
    expect(currentCommand(game, 2_000, seen(lost))).toBeNull()
    expect(currentCommand(game, 500, seen(lost))).toBe(lost)
  })

  it('takes a different command a later read has in flight', () => {
    const old = command({ command_id: 'c0', phase: 'confirmed', heardAt: 1_000 })
    expect(currentCommand({ ...game, pending_command: pending }, 2_000, seen(old))).toEqual(command({ heardAt: 2_000 }))
  })
})

describe('newerNotice', () => {
  const press = { text: 'Already off.', tone: 'done', at: 1_000 } as const
  const lock = { text: 'It’s on now, so it wasn’t locked.', tone: 'problem', at: 2_000 } as const

  it('says whichever came last: a press’s answer, or a lock’s', () => {
    expect(newerNotice(press, lock)).toBe(lock)
    expect(newerNotice({ ...press, at: 3_000 }, lock)).toEqual({ ...press, at: 3_000 })
    expect(newerNotice(null, lock)).toBe(lock)
    expect(newerNotice(press, null)).toBe(press)
    expect(newerNotice(null, null)).toBeNull()
  })
})

describe('shownLine', () => {
  const me = 'dana@example.org'
  it('shows whichever is newer: a notice from pressing a button, or word of the command', () => {
    const notice = { text: 'Already off.', tone: 'done', at: 2_000 } as const
    expect(shownLine(notice, command({ heardAt: 1_000 }), me)).toEqual({ text: 'Already off.', tone: 'done' })
    expect(shownLine(notice, command({ heardAt: 3_000 }), me)).toEqual({ text: 'Turning off…', tone: 'progress' })
    expect(shownLine(null, null, me)).toBeNull()
  })

  it('says it is sending until there is word of the command', () => {
    expect(shownLine(null, null, me, true)).toEqual({ text: 'Sending…', tone: 'progress' })
    expect(shownLine(null, command({ heardAt: 3_000 }), me, true)).toEqual({ text: 'Turning off…', tone: 'progress' })
  })
})

describe('refusalText', () => {
  it('says the session ended on a 401', () => {
    expect(refusalText(new ApiError(401, 'unauthenticated', 'x'), 'turn_off')).toBe(
      'Your session ended. Sign in again to switch games.',
    )
  })

  it('says the account can’t on a 403', () => {
    expect(refusalText(new ApiError(403, 'forbidden', 'x'), 'turn_off')).toBe('Your account can’t switch games.')
  })

  it('gives the server’s reason for anything else it refused', () => {
    expect(refusalText(new ApiError(409, 'not_controllable', 'the collector is offline'), 'reboot')).toBe(
      'Couldn’t reboot: the collector is offline',
    )
    expect(refusalText(new ApiError(409, 'machine_locked', 'M0021 is shutdown-locked — unlock it first'), 'turn_off')).toBe(
      'Couldn’t turn off: M0021 is shutdown-locked — unlock it first',
    )
  })

  it('says who holds the command already in flight', () => {
    const busy = new ApiError(409, 'command_in_flight', 'a reboot is already in flight', {
      command: { command_id: 'c9', kind: 'reboot', phase: 'dispatching', actor: 'sam@example.org', attempt: 1 },
    })
    expect(refusalText(busy, 'turn_off')).toBe('Sam is rebooting this.')
    expect(refusalText(new ApiError(409, 'command_in_flight', 'busy'), 'turn_off')).toBe(
      'Someone else is switching this game.',
    )
  })

  it('says outlets, not games, for an outlet with no game', () => {
    expect(refusalText(new ApiError(401, 'unauthenticated', 'x'), 'turn_off', 'outlets')).toBe(
      'Your session ended. Sign in again to switch outlets.',
    )
    expect(refusalText(new ApiError(403, 'forbidden', 'x'), 'turn_off', 'outlets')).toBe('Your account can’t switch outlets.')
    expect(refusalText(new ApiError(409, 'command_in_flight', 'busy'), 'turn_off', 'outlets')).toBe(
      'Someone else is switching this outlet.',
    )
    expect(notAllowedText('outlets')).toBe('Your account can’t switch outlets.')
    expect(notAllowedText('games')).toBe(NOT_ALLOWED_TEXT)
  })

  it('says it may not have been sent when juice took too long to answer', () => {
    expect(refusalText(new DOMException('signal timed out', 'TimeoutError'), 'turn_off')).toBe(
      'No answer from juice, so it may not have been sent. Check the status.',
    )
  })

  it('says it may not have been sent when juice never answered', () => {
    expect(refusalText(new TypeError('Failed to fetch'), 'turn_on')).toBe(
      'Couldn’t reach juice, so it may not have been sent. Check the status.',
    )
  })
})

describe('askFirstText', () => {
  it('asks, and names the button that goes ahead', () => {
    expect(askFirstText('turn_off')).toEqual({ question: 'Turn it off anyway?', confirm: 'Turn off' })
    expect(askFirstText('reboot')).toEqual({ question: 'Reboot it anyway?', confirm: 'Reboot' })
  })
})

describe('pressNotice', () => {
  const at = 1_000
  const now = at + 5_000

  it('is nothing before any press, while one waits, or once a command is accepted: the command speaks for it', () => {
    expect(pressNotice(null, now)).toBeNull()
    expect(pressNotice({ kind: 'turn_off', at, answer: 'waiting' }, now)).toBeNull()
    expect(pressNotice({ kind: 'turn_off', at, answer: 'accepted' }, now)).toBeNull()
  })

  it('says a game was already that way', () => {
    expect(pressNotice({ kind: 'turn_on', at, answer: 'already' }, now)).toEqual({ text: 'Already on.', tone: 'done', at })
  })

  it('gives a refusal its reason', () => {
    const press: Press = { kind: 'turn_off', at, answer: 'refused', error: new ApiError(403, 'forbidden', 'x') }
    expect(pressNotice(press, now)).toEqual({ text: 'Your account can’t switch games.', tone: 'problem', at })
  })

  it('stops saying it after a minute: by then the status above says what is true', () => {
    const press: Press = { kind: 'turn_on', at, answer: 'already' }
    expect(pressNotice(press, at + 60_000)).not.toBeNull()
    expect(pressNotice(press, at + 60_001)).toBeNull()
  })
})

describe('isSending', () => {
  it('is a press still waiting for its answer, and nothing else', () => {
    expect(isSending({ kind: 'reboot', at: 1, answer: 'waiting' })).toBe(true)
    expect(isSending({ kind: 'reboot', at: 1, answer: 'accepted' })).toBe(false)
    expect(isSending(null)).toBe(false)
  })
})
