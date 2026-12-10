import { describe, expect, it } from 'vitest'
import type { CalibrationRow } from '@/api/schema'
import type { CalibrationSegment } from '@/api/schema'
import { ApiError } from '@/api/client'
import {
  CALIBRATION_LABELS,
  inListOrder,
  minutesCell,
  minutesHeld,
  notCounting,
  otherLabels,
  refusalText,
  restingNote,
  segmentLine,
  sessionClock,
  sessionNote,
  thresholdsText,
} from './calibration'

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

describe('inListOrder: the games still missing a label first, then the rest, each by name', () => {
  const full = { attract: 600, playing: 30, abandoned: 61 }
  const names = (rows: CalibrationRow[]) => inListOrder(rows).map((each) => each.name)

  it('puts a game with any label at 0 before one with data under all three', () => {
    expect(
      names([
        row({ name: 'Aztec', seconds: full }),
        row({ name: 'Comet', seconds: { ...full, abandoned: 0 } }),
        row({ name: 'Blackout', seconds: { attract: 0, playing: 0, abandoned: 0 } }),
      ]),
    ).toEqual(['Blackout', 'Comet', 'Aztec'])
  })

  it('counts a few seconds ("<1") as data, not as 0', () => {
    expect(names([row({ name: 'Aztec', seconds: { ...full, playing: 5 } }), row({ name: 'Comet', seconds: { ...full, attract: 0 } })])).toEqual([
      'Comet',
      'Aztec',
    ])
  })

  it('puts a game with no meter among the rest: it shows dashes, and can never be given data', () => {
    expect(names([row({ name: 'Zeta', seconds: full }), row({ name: 'Duck Locker', metered: false }), row({ name: 'Yo-Yo' })])).toEqual([
      'Yo-Yo',
      'Duck Locker',
      'Zeta',
    ])
  })

  it('sorts names as people read them: case and accents aside', () => {
    expect(names([row({ name: 'pokémon' }), row({ name: 'Pinbot' }), row({ name: 'Pokemon II' })])).toEqual(['Pinbot', 'pokémon', 'Pokemon II'])
  })

  it('leaves the list it was given alone', () => {
    const rows = [row({ name: 'B' }), row({ name: 'A' })]
    inListOrder(rows)
    expect(rows.map((each) => each.name)).toEqual(['B', 'A'])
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

describe('otherLabels: what a running session can switch to', () => {
  it('is the other two, in order', () => {
    expect(otherLabels('playing')).toEqual(['attract', 'abandoned'])
  })
})

describe('notCounting: why a running session isn’t collecting, from the game’s status', () => {
  it('says so for a game drawing no power, or one juice can’t reach', () => {
    expect(notCounting('off')).toBe('Not counting: it isn’t drawing power.')
    expect(notCounting('no_draw')).toBe('Not counting: it isn’t drawing power.')
    expect(notCounting('unreachable')).toBe('Not counting: juice can’t reach it.')
  })

  it('says nothing of a game drawing power', () => {
    for (const status of ['powered', 'attract', 'playing', 'abandoned'] as const) expect(notCounting(status)).toBeNull()
  })
})

describe('thresholdsText: the game’s calibration today, in plain words', () => {
  it('says where juice draws its lines', () => {
    expect(thresholdsText({ abandoned_max_rsd: 2.5, playing_min_rsd: 12 })).toBe(
      'juice calls it Playing when its draw wobbles by more than 12%, and Abandoned when by less than 2.5%.',
    )
  })

  it('says when juice never calls it abandoned', () => {
    expect(thresholdsText({ abandoned_max_rsd: null, playing_min_rsd: 8 })).toBe(
      'juice calls it Playing when its draw wobbles by more than 8%, and never calls it Abandoned.',
    )
  })

  it('says when it isn’t calibrated', () => {
    expect(thresholdsText(null)).toBe('Uncalibrated: juice can say it is on, but not whether it is being played.')
  })
})

describe('segmentLine: one past session, as Recent lists it', () => {
  function segment(fields: Partial<CalibrationSegment> = {}): CalibrationSegment {
    return {
      segment_id: 1,
      label: 'attract',
      started_at: new Date(T0).toISOString(),
      ended_at: new Date(T0 + 150_000).toISOString(),
      started_by: 'dana@example.org',
      seconds: 150,
      measured: true,
      discarded: null,
      ...fields,
    }
  }
  const later = T0 + 12 * 60_000

  it('says the label and that it was kept, then how long it counted and when', () => {
    expect(segmentLine(segment(), later)).toEqual({ label: 'Attract', outcome: 'Kept', ran: '2:30 · 12 min ago' })
  })

  it('says why one was thrown away', () => {
    expect(segmentLine(segment({ discarded: 'cancelled' }), later).outcome).toBe('Discarded')
    expect(segmentLine(segment({ discarded: 'forgotten' }), later).outcome).toBe('Discarded: ran over an hour')
    expect(segmentLine(segment({ discarded: 'moved' }), later).outcome).toBe('Discarded: the game moved outlets')
  })

  it('says one still running is running, with no length: its clock is above', () => {
    const line = segmentLine(segment({ ended_at: null, seconds: 0 }), later)
    expect([line.outcome, line.ran]).toEqual(['Running', '12 min ago'])
  })
})

describe('refusalText: why a start, stop or cancel didn’t happen', () => {
  it('shows juice’s own reason as it sent it', () => {
    expect(refusalText(new ApiError(409, 'no_session', 'no calibration session is running'))).toBe(
      'juice said: no calibration session is running.',
    )
  })

  it('says when the session ended, or juice couldn’t be reached', () => {
    expect(refusalText(new ApiError(401, 'unauthenticated', 'sign in'))).toBe('Your session ended. Sign in again, then try again.')
    expect(refusalText(new TypeError('fetch failed'))).toBe('Can’t reach juice. Check the connection, then try again.')
    expect(refusalText(new DOMException('slow', 'TimeoutError'))).toBe('juice didn’t answer in time. Try again.')
  })
})
