import { describe, expect, it } from 'vitest'
import type { CalibrationRow } from '@/api/schema'
import { CALIBRATION_LABELS, minutesCell, minutesHeld, restingNote, sessionClock, sessionNote } from './calibration'

const T0 = Date.parse('2026-12-07T18:00:00+00:00')

function row(fields: Partial<CalibrationRow> = {}): CalibrationRow {
  return {
    asset_id: 'M0041',
    name: 'Add-A-Ball',
    metered: true,
    calibrated: true,
    seconds: { attract: 0, playing: 0, abandoned: 0 },
    session: null,
    ...fields,
  }
}

describe('the labels, in the order the screens show them', () => {
  it('is attract, playing, abandoned', () => {
    expect(CALIBRATION_LABELS).toEqual(['attract', 'playing', 'abandoned'])
  })
})

describe('minutesHeld: whole minutes of kept data', () => {
  it('says 0 for none, and under one for a few seconds rather than 0', () => {
    expect(minutesHeld(0)).toBe('0')
    expect(minutesHeld(1)).toBe('<1')
    expect(minutesHeld(59)).toBe('<1')
  })

  it('rounds down, so a column never claims a minute it lacks', () => {
    expect(minutesHeld(60)).toBe('1')
    expect(minutesHeld(119)).toBe('1')
    expect(minutesHeld(3600)).toBe('60')
  })
})

describe('minutesCell: what a row shows under a label', () => {
  it('is the minutes held', () => {
    expect(minutesCell(row({ seconds: { attract: 754, playing: 0, abandoned: 0 } }), 'attract')).toBe('12')
  })

  it('is a dash for a game with no meter, which can never have any: not 0, which reads as none yet', () => {
    expect(minutesCell(row({ metered: false }), 'attract')).toBe('–')
  })
})

describe('sessionClock: how long a session has run, as a stopwatch shows it', () => {
  it('counts minutes and seconds', () => {
    const started = new Date(T0).toISOString()
    expect(sessionClock(started, T0)).toBe('0:00')
    expect(sessionClock(started, T0 + 5_400)).toBe('0:05')
    expect(sessionClock(started, T0 + 65_000)).toBe('1:05')
    expect(sessionClock(started, T0 + 60 * 60_000)).toBe('60:00')
  })

  it('never runs backwards when this device’s clock is behind juice’s', () => {
    expect(sessionClock(new Date(T0).toISOString(), T0 - 3_000)).toBe('0:00')
  })
})

describe('sessionNote: what a row says while a session runs', () => {
  it('says what is being labelled, and for how long', () => {
    const session = { segment_id: 3, label: 'playing', started_at: new Date(T0).toISOString(), started_by: 'dana@example.org' } as const
    expect(sessionNote(session, T0 + 65_000)).toBe('Playing for 1:05')
  })
})

describe('restingNote: what a row with no session says under its name', () => {
  it('says a game with no energy meter has nothing to label', () => {
    expect(restingNote(row({ metered: false, calibrated: false }))).toBe('No meter')
  })

  it('says a game is uncalibrated, as its own page does', () => {
    expect(restingNote(row({ calibrated: false }))).toBe('Uncalibrated')
  })

  it('says nothing of a calibrated game at rest', () => {
    expect(restingNote(row())).toBeNull()
  })
})
