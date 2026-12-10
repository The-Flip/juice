// Calibration labelling (docs/app-v2/calibration.md): someone says what a game
// is doing, and juice keeps the power data that covered it. The labels are
// three of the statuses, and are called what the statuses are called.
import type { CalibrationRow, CalibrationSegment, CalibrationSession, CalibrationThresholds } from '@/api/schema'
import { requestProblem } from '@/api/client'
import { durationText } from './duration'
import { statusLabel, type Status } from './status'

export type CalibrationLabel = CalibrationSession['label']

export const CALIBRATION_LABELS: readonly CalibrationLabel[] = ['attract', 'playing', 'abandoned']

/** Whole minutes of kept data: "0", "<1" for a few seconds, else rounded down. */
export function minutesHeld(seconds: number): string {
  if (seconds === 0) return '0'
  if (seconds < 60) return '<1'
  return String(Math.floor(seconds / 60))
}

/** A game with a 0 in its row: one that can be given data and has none yet under some label. */
function stillMissingALabel(row: CalibrationRow): boolean {
  return CALIBRATION_LABELS.some((label) => minutesCell(row, label) === '0')
}

// In English wherever the device is set, as the games list sorts (games.ts).
const byName = new Intl.Collator('en', { sensitivity: 'base' })

/**
 * The calibration list's order: the games still missing a label first, as the
 * ones to go and label, then the rest (a game with no meter among them); each
 * by name.
 */
export function inListOrder(rows: readonly CalibrationRow[]): CalibrationRow[] {
  return rows.toSorted(
    (a, b) => Number(stillMissingALabel(b)) - Number(stillMissingALabel(a)) || byName.compare(a.name, b.name),
  )
}

/** A row's cell under a label: its minutes, or a dash for a game with no meter, which can never have any. */
export function minutesCell(row: CalibrationRow, label: CalibrationLabel): string {
  return row.metered ? minutesHeld(row.seconds[label]) : '–'
}

/**
 * How long a session has run, as a stopwatch shows it: "1:05". From juice's
 * `started_at` by this device's clock (docs/app-v2/calibration.md, Decided 2):
 * a clock behind juice's is held at 0:00, but one ahead adds its lead.
 */
export function sessionClock(startedAt: string, now: number): string {
  return stopwatch(Math.floor((now - Date.parse(startedAt)) / 1000))
}

function stopwatch(seconds: number): string {
  const whole = Math.max(0, seconds)
  return `${Math.floor(whole / 60)}:${String(whole % 60).padStart(2, '0')}`
}

/** What a game's row says under its name while a session runs: "Playing for 1:05". */
export function sessionNote(session: CalibrationSession, now: number): string {
  return `${statusLabel(session.label)} for ${sessionClock(session.started_at, now)}`
}

/** What a game's row with no session says under its name, if anything: in the words its own page uses. */
export function restingNote(row: CalibrationRow): string | null {
  if (!row.metered) return 'No meter'
  if (!row.calibrated) return 'Uncalibrated'
  return null
}

/** What a running session can switch to: the other two labels, in order. */
export function otherLabels(label: CalibrationLabel): CalibrationLabel[] {
  return CALIBRATION_LABELS.filter((each) => each !== label)
}

/**
 * Why a running session isn't collecting, if it isn't: only readings of a game
 * drawing power count (docs/app-v2/calibration.md, Decided 6).
 */
export function notCounting(status: Status): string | null {
  switch (status) {
    case 'off':
    case 'no_draw':
      return 'Not counting: it isn’t drawing power.'
    case 'unreachable':
      return 'Not counting: juice can’t reach it.'
    case 'powered':
    case 'attract':
    case 'playing':
    case 'abandoned':
      return null
    default: {
      const unknown: never = status
      throw new Error(`unknown status: ${String(unknown)}`)
    }
  }
}

/** The game's calibration today, in plain words: how much its draw wobbles is all juice goes by. */
export function thresholdsText(thresholds: CalibrationThresholds | null): string {
  if (thresholds === null) return 'Uncalibrated: juice can say it is on, but not whether it is being played.'
  const playing = `juice calls it Playing when its draw wobbles by more than ${thresholds.playing_min_rsd}%`
  if (thresholds.abandoned_max_rsd === null) return `${playing}, and never calls it Abandoned.`
  return `${playing}, and Abandoned when by less than ${thresholds.abandoned_max_rsd}%.`
}

export type SegmentLine = { label: string; outcome: string; ran: string }

/** One session, as Recent lists it: what and what became of it, then how long it counted and when. */
export function segmentLine(segment: CalibrationSegment, now: number): SegmentLine {
  const when = `${durationText(now - Date.parse(segment.started_at))} ago`
  return {
    label: statusLabel(segment.label),
    outcome: segmentOutcome(segment),
    // A running one's length is its clock, shown above it.
    ran: segment.ended_at === null ? when : `${stopwatch(segment.seconds)} · ${when}`,
  }
}

function segmentOutcome(segment: CalibrationSegment): string {
  if (segment.ended_at === null) return 'Running'
  const discarded = segment.discarded
  switch (discarded) {
    case null:
      return 'Kept'
    case 'cancelled':
      // Someone pressed Discard.
      return 'Discarded'
    case 'forgotten':
      return 'Discarded: ran over an hour'
    case 'moved':
      return 'Discarded: the game moved outlets'
    default: {
      const unknown: never = discarded
      throw new Error(`unknown discard: ${String(unknown)}`)
    }
  }
}

/** Why a start, stop or discard didn't happen: juice's own reason as it sent it, or why there was none. */
export function refusalText(error: unknown): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return 'Your session ended. Sign in again, then try again.'
    case 'not_allowed':
    case 'answered':
      return `juice said: ${problem.error.message}.`
    case 'unreachable':
      return 'Can’t reach juice. Check the connection, then try again.'
    case 'no_answer':
      return 'juice didn’t answer in time. Try again.'
    case 'unknown':
      return 'Something went wrong. Try again, and report it if it keeps happening.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}
