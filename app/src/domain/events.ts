// Who did what to a game recently (IA §4 "Game" item 3), from the audit
// log (api_v2.md §7 power-events): one line per thing done, newest first, so
// two people converging on one game can see what has been tried.
import type { PowerEvent } from '@/api/schema'
import { requestProblem } from '@/api/client'
import { clockText } from './clock'
import { who } from './commands'
import { UNUSED } from './strips'

/** How many entries the game page shows. */
export const RECENT_ENTRIES = 5

export interface RecentEntry {
  key: string
  text: string
  /** The same in a few words, where the graph has no room for `text`. */
  short?: string
  tone: 'done' | 'problem'
  /** When it happened (ms). */
  at: number
}

/**
 * The newest entries, from events newest first, for the person whose actor
 * is `me`, at most `limit` of them. A reboot's off and on halves become one entry, and so do an
 * overload shutdown and the lock juice set after it, and a move's two outlets.
 */
export function recentEntries(events: readonly PowerEvent[], me: string | null, limit = RECENT_ENTRIES): RecentEntry[] {
  const entries: RecentEntry[] = []
  let paired: PowerEvent | undefined
  for (const [i, event] of events.entries()) {
    if (event === paired) continue
    if (entries.length === limit) break
    const before = events[i + 1]
    if (before && isOverloadsLock(event, before)) {
      // One entry, said as the shutdown, with the reading that did it.
      paired = before
      const reason = before.error ? `: ${before.error}` : ''
      entries.push({
        key: String(event.event_id),
        text: `juice turned this off for drawing too much, and locked it off${reason}`,
        tone: 'done',
        at: Date.parse(event.ts),
      })
      continue
    }
    if (before && isOneMove(event, before)) {
      paired = before
      entries.push({ key: String(event.event_id), text: `${actorName(event, me)} moved this to another outlet`, tone: 'done', at: Date.parse(event.ts) })
      continue
    }
    if (before && areOneReboot(event, before)) paired = before
    entries.push({ key: String(event.event_id), ...describe(event, me), at: Date.parse(event.ts) })
  }
  return entries
}

/**
 * Whether `on` is the second half of the reboot `off` began, given they are
 * next to each other. No limit on the time between: the on half waits out
 * the hold and both halves' retries, and nothing else can be done to the
 * game while a reboot is under way.
 */
function areOneReboot(on: PowerEvent, off: PowerEvent): boolean {
  return (
    on.source === 'reboot' &&
    on.action === 'turn_on' &&
    off.source === 'reboot' &&
    off.action === 'turn_off' &&
    on.actor === off.actor
  )
}

/**
 * Whether `onto` and `off` are one move, given they are next to each other:
 * the game's new outlet labelled, after its old one was cleared, in one change
 * (the relabel's id is both rows' `operation_id`). Only a move that worked is
 * one entry; a failed half says itself.
 */
function isOneMove(onto: PowerEvent, off: PowerEvent): boolean {
  return (
    onto.action === 'assign' &&
    off.action === 'unassign' &&
    onto.result === 'ok' &&
    off.result === 'ok' &&
    onto.operation_id !== null &&
    onto.operation_id === off.operation_id
  )
}

function isMine(event: PowerEvent, me: string | null): boolean {
  return me !== null && event.actor === me
}

/** Who did it: you, juice, or the person by name. */
function actorName(event: PowerEvent, me: string | null): string {
  if (isMine(event, me)) return 'You'
  return event.actor === 'system' ? 'juice' : who(event.actor)
}

/** Whether `lock` is the lock an overload shutdown set after `off`, given they are next to each other. */
function isOverloadsLock(lock: PowerEvent, off: PowerEvent): boolean {
  return (
    lock.action === 'lock' &&
    lock.source === 'overload' &&
    off.action === 'turn_off' &&
    off.source === 'overload' &&
    off.result === 'ok'
  )
}

function describe(event: PowerEvent, me: string | null): Pick<RecentEntry, 'text' | 'short' | 'tone'> {
  const ok = event.result === 'ok' || event.result === 'shadow'
  const tone = ok ? 'done' : 'problem'
  const reason = event.error ? `: ${event.error}` : ''
  const name = actorName(event, me)
  const whose = isMine(event, me) ? 'Your' : `${name}’s`
  switch (event.action) {
    case 'lock': {
      // A lock moves no relay, so it says the same whatever its source: which way, and why.
      const why = event.message ? `: “${event.message}”` : ''
      return { tone, text: `${name} locked this ${event.lock_mode === 'on' ? 'on' : 'off'}${why}` }
    }
    case 'unlock':
      return { tone, text: `${name} unlocked this` }
    case 'assign':
      return { tone, text: ok ? `${name} put this on an outlet` : `${name} couldn’t put this on an outlet${reason}` }
    case 'unassign':
      return { tone, text: ok ? `${name} took this off its outlet` : `${name} couldn’t take this off its outlet${reason}` }
    case 'label':
      if (!ok) return { tone, text: `${name} couldn’t name this outlet${reason}` }
      return { tone, text: event.message === UNUSED ? `${name} marked this outlet unused` : `${name} named this outlet “${event.message ?? ''}”` }
    case 'turn_on':
    case 'turn_off':
    case 'reboot':
    case 'report':
      return describeSwitch(event, { tone, ok, reason, name, whose })
    default: {
      const unknown: never = event.action
      throw new Error(`unknown event action: ${String(unknown)}`)
    }
  }
}

/** Everything but a lock: said by what started it. */
function describeSwitch(
  event: PowerEvent,
  { tone, ok, reason, name, whose }: { tone: RecentEntry['tone']; ok: boolean; reason: string; name: string; whose: string },
): Pick<RecentEntry, 'text' | 'short' | 'tone'> {
  const to = event.action === 'turn_on' ? 'on' : 'off'
  switch (event.source) {
    case 'individual':
      return { tone, text: ok ? `${name} turned this ${to}` : `${name} couldn’t turn this ${to}${reason}` }
    case 'all_on':
    case 'all_off': {
      const button = event.source === 'all_on' ? 'All on' : 'All off'
      return {
        tone,
        text: ok ? `${name} turned this ${to} with ${button}` : `${name} couldn’t turn this ${to} with ${button}${reason}`,
      }
    }
    case 'reboot':
      // The on half says how the reboot ended; the off half alone, how it began.
      if (event.action === 'turn_on') {
        return { tone, text: ok ? `${name} rebooted this` : `${whose} reboot left this off${reason}` }
      }
      // The off half alone, or (from the old pages) a refused reboot's one row.
      return { tone, text: ok ? `${name} started a reboot` : `${name} couldn’t reboot this${reason}` }
    case 'overload':
      return {
        tone,
        text:
          event.result === 'shadow'
            ? `juice would have turned this off for drawing too much (overload protection is in shadow mode)${reason}`
            : ok
              ? `juice turned this off for drawing too much${reason}`
              : `juice couldn’t turn this off for drawing too much${reason}`,
      }
    // The detectors on trial only notice: the game was left as it was.
    case 'fuse':
      return {
        tone: 'problem',
        text: `juice noticed this drawing more than hard play does, and left it on (a detector on trial)${reason}`,
        short: 'juice: high draw',
      }
    case 'stuck_load':
      return {
        tone: 'problem',
        text: `juice noticed what may be a coil stuck on, and left it on (a detector on trial)${reason}`,
        short: 'juice: stuck coil?',
      }
    case 'flipfix': {
      const note = event.error ? `: ${event.error.replace(/^FlipFix: /, '')}` : ''
      return { tone, text: ok ? `juice reported this to FlipFix${note}` : `juice couldn’t report this to FlipFix${note}` }
    }
    default: {
      const unknown: never = event.source
      throw new Error(`unknown event source: ${String(unknown)}`)
    }
  }
}

const MINUTE = 60_000
const weekdayTime = new Intl.DateTimeFormat('en-US', { weekday: 'short' })
const monthDay = new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric' })
const monthDayYear = new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', year: 'numeric' })

/** When something happened, as said at `now`: "2 min ago", "9:02 AM", "Tue 9:02 AM", "Nov 23". */
export function whenText(at: number, now: number): string {
  const ago = now - at
  // A time a little ahead (the server's clock) is as good as now.
  if (ago < MINUTE) return 'just now'
  if (ago < 60 * MINUTE) return `${Math.floor(ago / MINUTE)} min ago`
  const days = daysBetween(at, now)
  if (days === 0) return clockText(at)
  if (days < 7) return `${weekdayTime.format(at)} ${clockText(at)}`
  return new Date(at).getFullYear() === new Date(now).getFullYear() ? monthDay.format(at) : monthDayYear.format(at)
}

/** Calendar days from `from` to `to`, on this device's calendar. */
function daysBetween(from: number, to: number): number {
  const midnight = (t: number) => {
    const d = new Date(t)
    return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime()
  }
  // Rounded: a day with a daylight-saving change is 23 or 25 hours.
  return Math.round((midnight(to) - midnight(from)) / (24 * 60 * MINUTE))
}

/** Why the list isn't there. Quiet: the rest of the page is unaffected, and the list is read again on reconnecting. */
export function recentLoadProblem(error: unknown): string {
  const lead = 'Couldn’t load who did what recently'
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
    case 'not_allowed':
    case 'answered':
      return `${lead}: ${problem.error.message}`
    case 'unreachable':
      return `${lead}: juice can’t be reached`
    case 'no_answer':
    case 'unknown':
      return `${lead}.`
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}
