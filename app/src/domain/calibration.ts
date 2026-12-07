// Calibration labelling (docs/app-v2/calibration.md): someone says what a game
// is doing, and juice keeps the power data that covered it. The labels are
// three of the statuses, and are called what the statuses are called.
import type { CalibrationRow, CalibrationSession } from '@/api/schema'
import { statusLabel } from './status'

export type CalibrationLabel = CalibrationSession['label']

export const CALIBRATION_LABELS: readonly CalibrationLabel[] = ['attract', 'playing', 'abandoned']

/** Whole minutes of kept data: "0", "<1" for a few seconds, else rounded down. */
export function minutesHeld(seconds: number): string {
  if (seconds === 0) return '0'
  if (seconds < 60) return '<1'
  return String(Math.floor(seconds / 60))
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
  const seconds = Math.max(0, Math.floor((now - Date.parse(startedAt)) / 1000))
  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`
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
