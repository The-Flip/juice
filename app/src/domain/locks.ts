// Locking a game the way it is, and unlocking it (IA §4 "Game" item 2;
// api_v2.md §6, "Locks"). A lock moves no relay, so there is no command to
// follow: the answer is the game as it now stands.
import type { Game } from '@/domain/games'
import { requestProblem } from '@/api/client'
import { inFlightText, NOT_ALLOWED_TEXT, SESSION_ENDED_TEXT, who, type Notice } from './commands'
import { whenText } from './events'
import { lockLabel } from './games'

/** The longest message a lock can carry. */
export const MAX_LOCK_MESSAGE = 200

/** What a lock says, wherever the game's own status is shown: which way, by whom and when, and why. */
export interface LockSummary {
  /** "Locked off by Dana · 2 min ago"; "Locked off · 2 min ago" to a visitor, who isn't told who. */
  text: string
  message: string | null
}

/**
 * The lock on a game, as said to the person whose actor is `me` (null for a
 * visitor, or before it is known who is looking); null when it isn't locked. A visitor isn't told who, even from a
 * game read before their session ended.
 */
export function lockNote(game: Game, me: string | null, now: number): LockSummary | null {
  const label = lockLabel(game.lock_mode)
  if (!label) return null
  const by = game.locked_by && me !== null ? ` by ${lockedBy(game.locked_by, me)}` : ''
  const when = game.locked_since ? ` · ${whenText(Date.parse(game.locked_since), now)}` : ''
  return { text: `${label}${by}${when}`, message: game.lock_message }
}

function lockedBy(actor: string, me: string): string {
  if (actor === me) return 'you'
  return actor === 'system' ? 'juice' : who(actor)
}

/** What Lock asks before pinning a game `mode`, and its button. */
export function lockQuestion(name: string, mode: 'on' | 'off'): { title: string; explain: string; confirm: string } {
  const leftAlone = mode === 'off' ? 'On, Reboot and All on' : 'Off, Reboot and All off'
  return {
    title: `Lock ${name} ${mode}?`,
    explain: `It stays ${mode} until someone unlocks it: ${leftAlone} leave it alone.`,
    confirm: `Lock ${mode}`,
  }
}

export type LockChangeKind = 'lock' | 'unlock'

/**
 * The latest lock or unlock asked for on a game, as its answer stands. Kept
 * per game, like a press, so a sheet switched to another game and back still
 * says why it was refused.
 */
export type LockChange =
  | { change: LockChangeKind; at: number; answer: 'waiting' | 'done' }
  | { change: LockChangeKind; at: number; answer: 'refused'; error: unknown }

/** How long a refusal stays under the buttons, as a press's does. */
const LOCK_NOTICE_MS = 60_000

/** What a lock or unlock has to say under the buttons: only a refusal, since the lock above says the rest. */
export function lockNotice(change: LockChange | null, now: number): Notice | null {
  if (!change || change.answer !== 'refused' || now - change.at > LOCK_NOTICE_MS) return null
  return { text: lockRefusalText(change.error, change.change), tone: 'problem', at: change.at }
}

/** Why a lock or an unlock didn't happen, or may not have. */
export function lockRefusalText(error: unknown, change: LockChangeKind): string {
  const done = change === 'lock' ? 'locked' : 'unlocked'
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return SESSION_ENDED_TEXT
    case 'not_allowed':
      return NOT_ALLOWED_TEXT
    case 'answered': {
      const { error } = problem
      if (error.code === 'command_in_flight') return inFlightText(error)
      if (error.code === 'relay_mismatch') {
        const relay = error.detail?.relay
        return relay
          ? `It’s ${relay} now, so it wasn’t locked. Lock it again to keep it ${relay}.`
          : 'juice has no reading of its outlet now, so it wasn’t locked.'
      }
      return `Couldn’t ${change} this: ${error.message}`
    }
    case 'no_answer':
      return `No answer from juice, so it may not have been ${done}. Check the status.`
    case 'unreachable':
      return `Couldn’t reach juice, so it may not have been ${done}. Check the status.`
    case 'unknown':
      return `Something went wrong. Check whether it is ${done} before trying again.`
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}
