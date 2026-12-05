// Switching a game (api_v2.md §6, IA §4 "Game" item 2): which of On,
// Off and Reboot a person may press, and what to say while a command runs and
// once it has ended. The lifecycle comes from the stream, never from the POST.
import type { PendingCommand } from '@/api/schema'
import type { Game } from '@/domain/games'
import { requestProblem, type ApiError } from '@/api/client'
import type { Session } from './session'

export type Kind = PendingCommand['kind']
/**
 * A command's phase as the server names it, or `lost`: this page heard
 * nothing more of it past the server's own timeout, so it can't say how it
 * ended. Never the server's `timed_out`, which says the outlet didn't move.
 */
export type Phase = PendingCommand['phase'] | 'lost'

/** A command as this client last heard of it, from the stream or a read. */
export interface TrackedCommand {
  command_id: string
  kind: Kind
  phase: Phase
  attempt: number
  /** Who pressed it; null when not known. */
  actor: string | null
  error: string | null
  /** When this client heard it (ms), to tell it from an older or newer read. */
  heardAt: number
}

/**
 * What this client last heard about a game's command: the command, or
 * that it was put out of sight (by a new press, or once "Turned off" has been
 * on screen long enough) at `at`, with the id of the one put away, so a late
 * 202 for it can't bring it back.
 */
export type Heard = { seen: 'command'; command: TrackedCommand } | { seen: 'dismissed'; at: number; commandId: string | null }

export type GameActions =
  | { kind: 'hidden' }
  | { kind: 'not_allowed' }
  | { kind: 'locked'; mode: 'on' | 'off' }
  /** `lockAs`: which way Lock would lock it (the way its outlet is now), or null when it can't be locked now. */
  | { kind: 'buttons'; enabled: Record<Kind, boolean>; lockAs: 'on' | 'off' | null }

/** Whether a game is being switched: its command is still under way. */
export function isBeingSwitched(command: TrackedCommand | null): boolean {
  return command !== null && !hasEnded(command.phase)
}

/** Whether a command has ended, one way or another. */
export function hasEnded(phase: Phase): boolean {
  switch (phase) {
    case 'accepted':
    case 'dispatching':
    case 'retrying':
    case 'awaiting_relay':
      return false
    case 'confirmed':
    case 'failed':
    case 'timed_out':
    case 'refused':
    case 'superseded':
    case 'lost':
      return true
    default: {
      const unknown: never = phase
      throw new Error(`unknown phase: ${String(unknown)}`)
    }
  }
}

/**
 * What this person can do to the game. Visitors see nothing (IA §6). A lock
 * replaces the buttons with Unlock. The button that would change nothing is
 * greyed out, and all of them are while a command is under way. Lock pins
 * the game the way its outlet is now (api_v2.md §6, "Locks"), so it waits
 * for a relay juice can vouch for: not one it last saw on a strip it can't
 * reach.
 */
export function gameActions(game: Game, command: TrackedCommand | null, session: Session): GameActions {
  if (session.kind !== 'signed_in') return { kind: 'hidden' }
  if (!session.canControlPower) return { kind: 'not_allowed' }
  if (game.lock_mode) return { kind: 'locked', mode: game.lock_mode }
  if (isBeingSwitched(command)) {
    return { kind: 'buttons', enabled: { turn_on: false, turn_off: false, reboot: false }, lockAs: null }
  }
  return {
    kind: 'buttons',
    enabled: { turn_on: game.relay !== 'on', turn_off: game.relay !== 'off', reboot: game.relay !== 'off' },
    lockAs: game.status === 'unreachable' ? null : game.relay,
  }
}

/** What this person can do to an outlet with no game: On and Off, nothing to reboot or lock. */
export type OutletActions =
  | { kind: 'hidden' }
  | { kind: 'not_allowed' }
  | { kind: 'buttons'; enabled: Record<'turn_on' | 'turn_off', boolean> }

/**
 * On and Off for an outlet with no game (a neon sign, a spare), by the
 * game's rules without its lock: visitors see nothing, the button that would
 * change nothing is greyed, and both are while a command is under way.
 */
export function outletActions(outlet: { relay: 'on' | 'off' | null }, command: TrackedCommand | null, session: Session): OutletActions {
  if (session.kind !== 'signed_in') return { kind: 'hidden' }
  if (!session.canControlPower) return { kind: 'not_allowed' }
  if (isBeingSwitched(command)) return { kind: 'buttons', enabled: { turn_on: false, turn_off: false } }
  return { kind: 'buttons', enabled: { turn_on: outlet.relay !== 'on', turn_off: outlet.relay !== 'off' } }
}

/**
 * Where a command is filed in what this client has heard: under its game's
 * asset tag, or, on an outlet with no game, under the outlet. One lifecycle
 * for both.
 */
export function commandKey(command: { asset_id: string | null; plug_id: number }): string {
  return command.asset_id ?? outletKey(command.plug_id)
}

/** The key an outlet's commands are filed under: never an asset tag. */
export function outletKey(plugId: number): string {
  return `outlet ${plugId}`
}

/**
 * The command heard of, if it is still to be shown. An outlet with no game
 * has no read of its own command to set against it, as a game has
 * (`currentCommand`): a command the stream went quiet about ends as `lost`.
 */
export function heardCommand(heard: Heard | null): TrackedCommand | null {
  return heard?.seen === 'command' ? heard.command : null
}

/** Turning off or rebooting a game someone is playing asks first. */
export function asksFirst(game: Game, kind: Kind): kind is Exclude<Kind, 'turn_on'> {
  return game.status === 'playing' && kind !== 'turn_on'
}

export type Tone = 'progress' | 'done' | 'problem'
export interface Line {
  text: string
  tone: Tone
}

const WORDS: Record<
  Kind,
  { doing: string; done: string; theirs: string; theirsDone: string; verb: string; verbThis: string; noun: string }
> = {
  turn_off: {
    doing: 'Turning off',
    done: 'Turned off',
    theirs: 'is turning this off',
    theirsDone: 'turned this off',
    verb: 'turn off',
    verbThis: 'turn this off',
    noun: 'turn-off',
  },
  turn_on: {
    doing: 'Turning on',
    done: 'Turned on',
    theirs: 'is turning this on',
    theirsDone: 'turned this on',
    verb: 'turn on',
    verbThis: 'turn this on',
    noun: 'turn-on',
  },
  reboot: { doing: 'Rebooting', done: 'Rebooted', theirs: 'is rebooting this', theirsDone: 'rebooted this', verb: 'reboot', verbThis: 'reboot this', noun: 'reboot' },
}


/** Who someone is, at the start of a line: the name part of their email, capitalised. */
export function who(actor: string): string {
  const name = actor.split('@')[0] || actor
  return name.charAt(0).toUpperCase() + name.slice(1)
}

/** What to say about a command, to the person whose commands carry the actor `me`. */
export function commandLine(command: TrackedCommand, me: string | null): Line {
  const words = WORDS[command.kind]
  const mine = command.actor === null ? false : command.actor === me
  // Someone else's, named; an unknown actor reads as yours once it has ended
  // (it came from your own 202), and as "Someone" while under way.
  const them = !mine && command.actor ? who(command.actor) : null
  const doing = mine ? `${words.doing}…` : `${them ?? 'Someone'} ${words.theirs}…`
  const reason = command.error ? `: ${command.error}` : '.'
  switch (command.phase) {
    case 'accepted':
    case 'dispatching':
      return { tone: 'progress', text: doing }
    case 'retrying':
      return { tone: 'progress', text: `${doing} retrying, attempt ${command.attempt}` }
    case 'awaiting_relay':
      return { tone: 'progress', text: `${doing} waiting for the outlet to confirm` }
    case 'confirmed':
      return { tone: 'done', text: them ? `${them} ${words.theirsDone}` : words.done }
    case 'failed':
    case 'refused':
      return {
        tone: 'problem',
        text: them ? `${them} couldn’t ${words.verbThis}${reason}` : `Couldn’t ${words.verb}${reason}`,
      }
    case 'timed_out':
      return {
        tone: 'problem',
        text: them
          ? `The outlet never confirmed ${them}’s ${words.noun}. Check the status.`
          : 'The outlet never confirmed. Check the status before trying again.',
      }
    case 'superseded':
      return {
        tone: 'problem',
        text: them ? `${them}’s ${words.noun} was overtaken by a later command.` : 'Overtaken by a later command.',
      }
    case 'lost':
      return { tone: 'problem', text: 'Lost track of this command. Check the status.' }
    default: {
      const unknown: never = command.phase
      throw new Error(`unknown phase: ${String(unknown)}`)
    }
  }
}

/**
 * The command to show: what the stream said, unless a read since says
 * otherwise. A read that finds nothing in flight drops a command the stream
 * left under way (its end was missed while disconnected), but keeps how one
 * ended. A read that finds a different command in flight shows that one.
 * Nothing shows after a dismissal, until a read after it.
 */
export function currentCommand(game: Game, readAt: number, heardOf: Heard | null): TrackedCommand | null {
  if (heardOf?.seen === 'dismissed' && heardOf.at >= readAt) return null
  const heard = heardOf?.seen === 'command' ? heardOf.command : null
  if (heard && heard.heardAt > readAt) return heard
  const pending = game.pending_command
  // `lost` is only this page not knowing; a read since knows better.
  if (!pending) return heard && hasEnded(heard.phase) && heard.phase !== 'lost' ? heard : null
  if (heard && heard.command_id === pending.command_id) return heard
  return {
    command_id: pending.command_id,
    kind: pending.kind,
    phase: pending.phase,
    attempt: pending.attempt,
    actor: pending.actor ?? null,
    error: null,
    heardAt: readAt,
  }
}

/** Something to say from pressing a button: a refusal, or "Already off." */
export interface Notice extends Line {
  at: number
}

/** Of a press's answer and a lock's, the one given last. */
export function newerNotice(press: Notice | null, lock: Notice | null): Notice | null {
  if (!press || !lock) return press ?? lock
  return lock.at > press.at ? lock : press
}

/**
 * The line under the buttons: the newer of a notice and word of the command,
 * or "Sending…" while a press waits for its answer with no word yet.
 */
export function shownLine(notice: Notice | null, command: TrackedCommand | null, me: string | null, sending = false): Line | null {
  if (notice && (!command || notice.at >= command.heardAt)) return { text: notice.text, tone: notice.tone }
  if (command) return commandLine(command, me)
  return sending ? { text: 'Sending…', tone: 'progress' } : null
}

/** What to say when a press was answered with nothing to follow. */
export function alreadyText(kind: Kind): string {
  switch (kind) {
    case 'turn_off':
      return 'Already off.'
    case 'turn_on':
      return 'Already on.'
    case 'reboot':
      return 'Nothing to do.'
    default: {
      const unknown: never = kind
      throw new Error(`unknown kind: ${String(unknown)}`)
    }
  }
}

/** What is being switched: games, or (on a strip's page) outlets with no game. */
export type Switching = 'games' | 'outlets'

/** Why someone can't switch games, as a press, a run or its preview says it. */
export const SESSION_ENDED_TEXT = sessionEndedText('games')
export const NOT_ALLOWED_TEXT = notAllowedText('games')

export function sessionEndedText(what: Switching): string {
  return `Your session ended. Sign in again to switch ${what}.`
}

export function notAllowedText(what: Switching): string {
  return `Your account can’t switch ${what}.`
}

/** What to say when a press was refused, or never answered. */
export function refusalText(error: unknown, kind: Kind, what: Switching = 'games'): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return sessionEndedText(what)
    case 'not_allowed':
      return notAllowedText(what)
    case 'answered': {
      const { error } = problem
      if (error.code !== 'command_in_flight') return `Couldn’t ${WORDS[kind].verb}: ${error.message}`
      return inFlightText(error, what)
    }
    case 'no_answer':
      return 'No answer from juice, so it may not have been sent. Check the status.'
    case 'unreachable':
      return 'Couldn’t reach juice, so it may not have been sent. Check the status.'
    case 'unknown':
      return 'Something went wrong. Check the status before trying again.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}

/** Who is switching the game (or outlet), from a `command_in_flight` refusal. */
export function inFlightText(error: ApiError, what: Switching = 'games'): string {
  const holder = error.detail?.command
  if (holder) return `${who(holder.actor)} ${WORDS[holder.kind].theirs}.`
  return `Someone else is switching this ${what === 'games' ? 'game' : 'outlet'}.`
}

/** The question asked before turning off or rebooting a game being played, and its button. */
export function askFirstText(kind: Exclude<Kind, 'turn_on'>): { question: string; confirm: string } {
  return kind === 'reboot'
    ? { question: 'Reboot it anyway?', confirm: 'Reboot' }
    : { question: 'Turn it off anyway?', confirm: 'Turn off' }
}

/**
 * The latest press of On, Off or Reboot on a game, as its answer stands:
 * waiting for it, a command accepted (the stream says how that goes),
 * nothing to do because the game was already that way, or refused. `at`
 * is when it was pressed. Kept per game, not per screen, so a sheet
 * closed mid-press and opened again finds it where it got to.
 */
export type Press =
  | { kind: Kind; at: number; answer: 'waiting' | 'accepted' | 'already' }
  | { kind: Kind; at: number; answer: 'refused'; error: unknown }

/** How long a press's answer stays under the buttons: long enough to come back to, short enough not to outlive the truth. */
export const PRESS_NOTICE_MS = 60_000

/**
 * What a press has to say for itself under the buttons, beside what its
 * command says, for a minute: after that the status above it is what's
 * true (a strip switched by hand, a collector come back).
 */
export function pressNotice(press: Press | null, now: number, what: Switching = 'games'): Notice | null {
  if (!press || now - press.at > PRESS_NOTICE_MS) return null
  switch (press.answer) {
    case 'waiting':
    case 'accepted':
      return null
    case 'already':
      return { text: alreadyText(press.kind), tone: 'done', at: press.at }
    case 'refused':
      return { text: refusalText(press.error, press.kind, what), tone: 'problem', at: press.at }
    default: {
      const unknown: never = press
      throw new Error(`unknown press: ${JSON.stringify(unknown)}`)
    }
  }
}

/** Whether a press is still waiting for juice's answer: the buttons wait with it. */
export function isSending(press: Press | null): boolean {
  return press?.answer === 'waiting'
}
