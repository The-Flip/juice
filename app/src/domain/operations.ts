// Turn all on and Turn all off (api_v2.md §6 "Bulk operations", IA §3 item 5):
// what the confirmation says, how a run is going, and what it did. Games
// are counted apart from empty outlets: "turned off 18 games" is what the
// front desk cares about.
import type { BulkOperation, OperationFailure, OperationPlan, OperationSkip, OperationTarget } from '@/api/schema'
import { describeLoadError, requestProblem } from '@/api/client'
import { NOT_ALLOWED_TEXT, SESSION_ENDED_TEXT, who } from './commands'
import { whenText } from './events'
import type { Session } from './session'
import { count } from './words'

export type OperationKind = BulkOperation['kind']

/**
 * A run as this client last heard of it: `live` while the stream is telling
 * of it, `lost` when a new connection found nothing running before the stream
 * said how it ended.
 */
export type HeardOperation = { heard: 'live'; operation: BulkOperation } | { heard: 'lost'; operation: BulkOperation }

const WORDS: Record<OperationKind, { on: string; doing: string; done: string; everything: string }> = {
  all_on: { on: 'on', doing: 'Turning on', done: 'Turned on', everything: 'turning everything on' },
  all_off: { on: 'off', doing: 'Turning off', done: 'Turned off', everything: 'turning everything off' },
}

/** Why a game was left alone, in a list of counts ("2 being played"). Also the order they're listed in. */
const SKIP_WHY: Record<OperationSkip['reason'], string> = {
  playing: 'being played',
  locked_on: 'locked on',
  locked_off: 'locked off',
  no_reading: 'with no reading',
  already_on: 'already on',
  already_off: 'already off',
}

const games = (n: number) => count(n, 'game')
const emptyOutlets = (n: number) => count(n, 'empty outlet')
const isGame = (target: OperationTarget) => target.asset_id !== null

/** What was switched: "3 games and 1 empty outlet", or null for nothing. */
function switchedText(targets: readonly OperationTarget[]): string | null {
  const m = targets.filter(isGame).length
  const o = targets.length - m
  if (m && o) return `${games(m)} and ${emptyOutlets(o)}`
  if (m) return games(m)
  if (o) return emptyOutlets(o)
  return null
}

function skipsText(skipped: readonly OperationSkip[]): string | null {
  const groups = skipGroups(skipped)
  if (groups.length === 0) return null
  return `Skips ${groups.map((group) => `${group.count} ${SKIP_WHY[group.reason]}`).join(', ')}.`
}

function skipGroups(skipped: readonly OperationSkip[]): { reason: OperationSkip['reason']; count: number; games: OperationSkip[] }[] {
  return (Object.keys(SKIP_WHY) as OperationSkip['reason'][])
    .map((reason) => {
      const these = skipped.filter((skip) => skip.reason === reason)
      // Already that way is the expected case, and can be 31 long: a count is enough.
      const named = reason === 'already_on' || reason === 'already_off' ? [] : these
      return { reason, count: these.length, games: named }
    })
    .filter((group) => group.count > 0)
}

export interface PlanText {
  title: string
  /** What it switches, and in what order. */
  does: string
  /** What it leaves alone, counted by why; null when nothing. */
  skips: string | null
  /** The games in play it leaves on, by name: nobody's game ends by accident. */
  inPlay: string[]
  /** The confirm button, or null when there is nothing to do. */
  confirm: string | null
}

/** The confirmation's question, before the preview has answered. */
export function askTitle(kind: OperationKind): string {
  return `Turn all games ${WORDS[kind].on}?`
}

/** The confirmation, from the server's preview of what a start would do now. */
export function planText(plan: OperationPlan): PlanText {
  const words = WORDS[plan.kind]
  const m = plan.targets.filter(isGame).length
  const o = plan.targets.length - m
  let does: string
  if (m && o) does = `Turns ${words.on} ${emptyOutlets(o)} at once, then ${games(m)}, one at a time, oldest first.`
  else if (m) does = `Turns ${words.on} ${games(m)}, one at a time, oldest first.`
  else if (o) does = `Turns ${words.on} ${emptyOutlets(o)}.`
  else does = `Nothing to turn ${words.on}.`
  return {
    title: askTitle(plan.kind),
    does,
    skips: skipsText(plan.skipped),
    inPlay: plan.skipped.filter((skip) => skip.reason === 'playing').map((skip) => skip.name),
    confirm: plan.targets.length ? `Turn all ${words.on}` : null,
  }
}

/** How far it has got: switched or failed, of everything it will switch. */
export function progressOf(operation: BulkOperation): { done: number; total: number } {
  return { done: done(operation), total: operation.targets.length }
}

function done(operation: BulkOperation): number {
  return operation.switched.length + operation.failed.length
}

/** "Turning off · 12 of 31 · started by Dana 2 min ago", to the person whose actor is `me`. */
export function progressText(operation: BulkOperation, me: string | null, now: number): string {
  const by = operation.started_by === me ? 'you' : who(operation.started_by)
  const when = whenText(Date.parse(operation.started_at), now)
  return `${WORDS[operation.kind].doing} · ${done(operation)} of ${operation.targets.length} · started by ${by} ${when}`
}

export interface Summary {
  headline: string
  tone: 'done' | 'problem'
  failed: OperationFailure[]
  /** What the list of failures is called: "Didn’t turn off". */
  failedLabel: string
  /** What was left alone, by why: games named, except those already that way. */
  skipped: { why: string; count: number; games: OperationSkip[] }[]
}

/** What a run did, once it has ended (or this client lost track of it). */
export function summaryOf(heard: HeardOperation): Summary {
  const { operation } = heard
  const words = WORDS[operation.kind]
  const switched = switchedText(operation.switched)
  const turned = switched ? `${words.done} ${switched}.` : null
  const failed = operation.failed.length ? `${operation.failed.length} didn’t turn ${words.on}.` : null
  const progress = `${done(operation)} of ${operation.targets.length}`
  let headline: string
  if (heard.heard === 'lost') {
    headline = `Lost track of ${words.doing.toLowerCase()} at ${progress}: the connection dropped. Check the games above.`
  } else if (operation.state === 'cancelled') {
    headline = [`Stopped after ${progress}.`, turned, failed].filter(Boolean).join(' ')
  } else if (!operation.targets.length) {
    headline = `Nothing needed turning ${words.on}.`
  } else {
    headline = [turned, failed].filter(Boolean).join(' ') || `Turned nothing ${words.on}.`
  }
  return {
    headline,
    tone: heard.heard === 'lost' || operation.failed.length ? 'problem' : 'done',
    failed: operation.failed,
    failedLabel: `Didn’t turn ${words.on}`,
    skipped: skipGroups(operation.skipped).map(({ reason, count, games }) => ({
      why: SKIP_WHY[reason].charAt(0).toUpperCase() + SKIP_WHY[reason].slice(1),
      count,
      games,
    })),
  }
}

/**
 * Word of a run, from the stream or an answer: the run to show now, or null
 * if what is held is newer. Answers and frames can cross (a 202 arriving after
 * the first step's frame), so an older word of the same run never undoes a
 * newer one.
 */
export function laterWord(held: HeardOperation | null, word: BulkOperation): BulkOperation | null {
  if (!held || held.operation.operation_id !== word.operation_id) return word
  if (word.state !== 'running') {
    // Of two words of how it ended, the one that has heard of more.
    const heldEnded = held.heard === 'live' && held.operation.state !== 'running'
    return !heldEnded || done(word) > done(held.operation) ? word : null
  }
  if (held.operation.state !== 'running') return null
  return done(word) > done(held.operation) || held.heard === 'lost' ? word : null
}

/**
 * Word of any run, for the run this device started (`mine`): it follows its
 * own run, keeps how that ended through anyone else's, and loses track of it
 * if another is going while it still thought its own was.
 */
/** A run this device kept, if it has the shape of one: what's kept can be from an older version. */
export function keptOperation(kept: unknown): HeardOperation | null {
  if (typeof kept !== 'object' || kept === null) return null
  const { heard, operation } = kept as { heard?: unknown; operation?: Partial<Record<keyof BulkOperation, unknown>> }
  if (heard !== 'live' && heard !== 'lost') return null
  if (typeof operation !== 'object' || operation === null) return null
  const lists = [operation.targets, operation.switched, operation.failed, operation.skipped]
  if (typeof operation.operation_id !== 'string' || !(operation.kind === 'all_on' || operation.kind === 'all_off')) return null
  if (typeof operation.state !== 'string' || typeof operation.started_at !== 'string' || !lists.every(Array.isArray)) return null
  return kept as HeardOperation
}

export function hearMine(mine: HeardOperation | null, word: BulkOperation): HeardOperation | null {
  if (!mine) return null
  if (mine.operation.operation_id === word.operation_id) {
    const later = laterWord(mine, word)
    return later ? { heard: 'live', operation: later } : mine
  }
  if (mine.heard === 'live' && mine.operation.state === 'running') return { heard: 'lost', operation: mine.operation }
  return mine
}

const isRunning = (heard: HeardOperation | null): heard is HeardOperation =>
  heard?.heard === 'live' && heard.operation.state === 'running'

export type OpenAndClose =
  | { kind: 'hidden' }
  /** How this device's run ended, if it did, above the buttons or a run going. */
  | { kind: 'shown'; summary: HeardOperation | null; now: { kind: 'buttons' } | { kind: 'running'; operation: BulkOperation; stop: StopButton } }

/**
 * Stop, while a run goes: `offered`; `asked` once juice has taken the stop,
 * which happens between games, so the run goes on a little; `not_allowed`
 * for someone who can't switch games.
 */
export type StopButton = 'offered' | 'asked' | 'not_allowed'

/**
 * The bottom of the hub (IA §3 item 5). Staff only: a visitor isn't told of runs at all
 * (the stream doesn't send them). Someone who can't switch games sees a
 * run, but no buttons. How a run ended is shown only on the device that
 * started it (`mine`), until it is dismissed there; while it runs, it shows
 * as any run does.
 */
export function openAndClosePanel(
  session: Session,
  live: HeardOperation | null,
  mine: HeardOperation | null,
  stopAskedFor: string | null,
): OpenAndClose {
  if (session.kind !== 'signed_in') return { kind: 'hidden' }
  // Only the stream says a run is going: this device's own may have ended while it was away.
  const running = isRunning(live) ? live.operation : null
  const summary = mine && !isRunning(mine) ? mine : null
  if (running) {
    const stop = !session.canControlPower ? 'not_allowed' : stopAskedFor === running.operation_id ? 'asked' : 'offered'
    return { kind: 'shown', summary, now: { kind: 'running', operation: running, stop } }
  }
  return session.canControlPower ? { kind: 'shown', summary, now: { kind: 'buttons' } } : { kind: 'hidden' }
}

/** What to say when a start was refused, or never answered. */
export function startRefusalText(error: unknown): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return SESSION_ENDED_TEXT
    case 'not_allowed':
      return NOT_ALLOWED_TEXT
    case 'answered': {
      const { error } = problem
      const running = error.detail?.operation
      if (error.code === 'operation_in_progress' && running) {
        return `${who(running.started_by)} is already ${WORDS[running.kind].everything}.`
      }
      return `Couldn’t start: ${error.message}`
    }
    case 'no_answer':
      return 'No answer from juice, so it may not have started. Check the games above.'
    case 'unreachable':
      return 'Couldn’t reach juice, so it may not have started. Check the games above.'
    case 'unknown':
      return 'Something went wrong. Check the games above before trying again.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}

/** What to say when Stop was refused, or never answered: the run may well go on. */
export function stopRefusalText(error: unknown): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return 'Your session ended. Sign in again to stop it.'
    case 'not_allowed':
      return 'Your account can’t stop it.'
    case 'answered':
      // It ended between the last word of it and the stop.
      if (problem.error.code === 'unknown_operation') return 'It had already finished.'
      return `Couldn’t stop it: ${problem.error.message}`
    case 'no_answer':
    case 'unreachable':
    case 'unknown':
      return 'Couldn’t reach juice, so it may still be running.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}

/** Why the confirmation can't say what a start would do. */
export function previewProblem(error: unknown): string {
  return requestProblem(error).kind === 'session_ended' ? SESSION_ENDED_TEXT : describeLoadError(error)
}
