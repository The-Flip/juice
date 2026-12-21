import { describe, expect, it } from 'vitest'
import type { MachinePower } from '@/api/schema'
import {
  DAY,
  FIRST,
  HOUR,
  MINUTE,
  SECOND,
  type Power,
  eventMarks,
  extend,
  fromMachinePower,
  midnight,
  midnightAfter,
  needsRead,
  readRange,
  readout,
  scaleFor,
  showsEvents,
  statusRuns,
  stepFor,
  wattsText,
} from './power'

const T0 = Date.parse('2026-12-20T18:00:00Z') // noon at the museum, a Sunday

function power(avg: (number | null)[], step = SECOND, status: Power['status'] = null): Power {
  return { start: T0, step, avg, peak: avg.map((w) => (w === null ? null : w + 1)), status, readAt: T0 + avg.length * step }
}

describe('stepFor', () => {
  it('is a second a pixel up close, so every reading shows', () => {
    expect(stepFor(390 * SECOND, 390)).toBe(SECOND)
  })
  it('is the smallest that fits the width', () => {
    expect(stepFor(HOUR, 390)).toBe(10 * SECOND)
    expect(stepFor(DAY, 1200)).toBe(2 * MINUTE)
  })
  it('is whole days past three weeks, or the nights are all there is to see', () => {
    expect(stepFor(22 * DAY, 4000)).toBe(DAY)
  })
})

describe('fromMachinePower', () => {
  it('takes the times as milliseconds', () => {
    const wire: MachinePower = {
      asset_id: 'M0001',
      start: '2026-12-20T18:00:00+00:00',
      step: 60,
      now: '2026-12-20T18:02:30+00:00',
      detailed_from: null,
      avg_watts: [1, 2, 3],
      peak_watts: [1, 2, 3],
      status: ['off', 'attract', null],
    }
    expect(fromMachinePower(wire)).toEqual({
      start: T0,
      step: MINUTE,
      avg: [1, 2, 3],
      peak: [1, 2, 3],
      status: ['off', 'attract', null],
      readAt: T0 + 150 * SECOND,
    })
  })
})

describe('reading', () => {
  const view = { from: T0, to: T0 + HOUR }
  it('asks for a margin either side, never before July or after now', () => {
    expect(readRange(view, T0 + HOUR)).toEqual({ start: T0 - 45 * MINUTE, end: T0 + HOUR + SECOND })
    expect(readRange({ from: FIRST, to: FIRST + HOUR }, T0).start).toBe(FIRST)
  })
  it('reads again when what it has no longer covers the view, or the step changed', () => {
    const have = { ...power(new Array(7200).fill(1), SECOND), start: T0 - 30 * MINUTE }
    expect(needsRead(null, view, SECOND)).toBe(true)
    expect(needsRead(have, view, SECOND)).toBe(false)
    expect(needsRead(have, view, 10 * SECOND)).toBe(true)
    expect(needsRead(have, { from: T0 - HOUR, to: T0 }, SECOND)).toBe(true)
  })
  it('reads again while live once the stream has added half a view, so what it adds stays small', () => {
    const have = { ...power(new Array(7200).fill(1), SECOND), start: T0 - 30 * MINUTE, readAt: T0 + HOUR }
    const later = (d: number) => ({ from: T0 + d, to: T0 + HOUR + d })
    expect(needsRead(have, later(20 * MINUTE), SECOND, true)).toBe(false)
    expect(needsRead(have, later(31 * MINUTE), SECOND, true)).toBe(true)
  })
})

describe('extend: the stream\u2019s readings after the last read', () => {
  it('adds buckets for them, and holds the last until now while live', () => {
    const got = extend(power([100, 100], SECOND, ['attract', 'attract']), [{ at: T0 + 3 * SECOND, watts: 200, status: 'playing' }], T0 + 6 * SECOND)
    expect(got.avg).toEqual([100, 100, 100, 200, 200, 200])
    expect(got.status).toEqual(['attract', 'attract', 'attract', 'playing', 'playing', 'playing'])
  })
  it('holds what was read until now when the stream has said nothing new: the stream sends only changes', () => {
    const got = extend(power([100, 100], SECOND, ['off', 'off']), [], T0 + 5 * SECOND)
    expect(got.avg).toEqual([100, 100, 100, 100, 100])
    expect(got.status).toEqual(['off', 'off', 'off', 'off', 'off'])
  })
  it('averages them within a bucket and keeps their peak', () => {
    const samples = [10, 20, 30].map((watts, i) => ({ at: T0 + MINUTE + i * SECOND, watts, status: 'attract' as const }))
    const got = extend(power([5], MINUTE), samples, T0 + MINUTE + 3 * SECOND)
    expect(got.avg).toEqual([5, 20])
    expect(got.peak).toEqual([6, 30])
  })
  it('extends a read of now that the server was slow to answer: its buckets end before it answered', () => {
    const slow = { ...power([100, 100], SECOND, ['attract', 'attract']), readAt: T0 + 5 * SECOND }
    const got = extend(slow, [{ at: T0 + 5 * SECOND, watts: 220, status: 'attract' }], T0 + 6 * SECOND)
    expect(got.avg.at(-1)).toBe(220)
  })
  it('leaves a stretch read in the past alone: the stream is about now', () => {
    const past = { ...power([5, 6]), readAt: T0 + DAY }
    expect(extend(past, [], T0 + DAY)).toBe(past)
  })
  it('takes little time for a long day of readings', () => {
    const samples = Array.from({ length: 3 * 3600 }, (_, i) => ({ at: T0 + 2 * SECOND + i * SECOND, watts: i % 300, status: null }))
    const started = performance.now()
    const got = extend(power([5, 6]), samples, T0 + 3 * HOUR)
    expect(got.avg).toHaveLength(3 * 3600)
    expect(performance.now() - started).toBeLessThan(100)
  })
  it('holds the floor’s reading heard in the last bucket read, though that bucket was only partly over', () => {
    // A steady game sends no change: what the floor had when the graph read is all it will hear.
    const read = { ...power([null], SECOND, [null]), readAt: T0 + 500 }
    const got = extend(read, [{ at: T0 + 500, watts: 220, status: 'attract' }], T0 + 2 * SECOND)
    expect(got.avg).toEqual([null, 220])
    expect(got.status).toEqual([null, 'attract'])
  })
  it('changes nothing already read', () => {
    const got = extend(power([5, 6]), [{ at: T0, watts: 50, status: null }], T0 + 2 * SECOND)
    expect(got.avg).toEqual([5, 6])
  })
})

describe('readout', () => {
  const data = power([100, 110, 120, null], SECOND, ['attract', 'attract', 'playing', null])
  const now = T0 + 4 * SECOND
  it('is the newest reading while live', () => {
    expect(readout(data, { from: T0, to: now }, null, true, now)).toEqual({ when: '12:00:04 PM', whenNote: 'Sun, Dec 20', watts: '120 W', wattsNote: 'Playing' })
  })
  it('is the moment pointed at', () => {
    expect(readout(data, { from: T0, to: now }, T0 + 1500, true, now)).toEqual({ when: '12:00:01 PM', whenNote: 'Sun, Dec 20', watts: '110 W', wattsNote: 'Attract' })
  })
  it('is the average of what is in view, when it is not live', () => {
    expect(readout(data, { from: T0, to: T0 + 3 * SECOND }, null, false, now)).toMatchObject({ watts: '110 W', wattsNote: 'average' })
  })
  it('says a whole day by its name', () => {
    const day = power([150], DAY)
    const midnight = Date.parse('2026-12-20T06:00:00Z')
    const got = readout({ ...day, start: midnight }, { from: midnight, to: midnight + DAY }, midnight + HOUR, false, now)
    expect(got).toMatchObject({ when: 'Sun, Dec 20', whenNote: 'average that day' })
  })
  it('says no reading for a view that ends before what was read, while its read is under way', () => {
    expect(readout(data, { from: T0 - 5 * SECOND, to: T0 - 2 * SECOND }, null, false, now)).toMatchObject({ watts: '–' })
  })
  it('says no reading for a moment pointed at past what was read, rather than the last one read', () => {
    const read = power([100, 110, 120], SECOND, ['attract', 'attract', 'playing'])
    expect(readout(read, { from: T0, to: T0 + 20 * SECOND }, T0 + 10 * SECOND, false, now)).toMatchObject({ watts: '–', wattsNote: 'no reading' })
    expect(readout(read, { from: T0 - 5 * SECOND, to: T0 + 4 * SECOND }, T0 - 2 * SECOND, false, now)).toMatchObject({ watts: '–' })
  })
  it('says when there is no reading', () => {
    expect(readout(power([null]), { from: T0, to: T0 + SECOND }, T0, false, now)).toMatchObject({ watts: '–', wattsNote: 'no reading' })
  })
})

describe('wattsText', () => {
  it('reads as a person says it', () => {
    expect(wattsText(0.04)).toBe('0 W')
    expect(wattsText(4.26)).toBe('4.3 W')
    expect(wattsText(181.6)).toBe('182 W')
    expect(wattsText(1450)).toBe('1.45 kW')
  })
})

describe('scaleFor', () => {
  const view = { from: T0, to: T0 + 4 * SECOND }
  it('fits the highest peak in view, in round steps', () => {
    expect(scaleFor(power([100, 200, 380, 90]), view, null, false)).toEqual({ max: 600, interval: 200 })
  })
  it('stays put while what is in view still fits it well, so a live graph doesn\u2019t jump', () => {
    // 410 W alone would make 0–600 W; a graph already at 0–800 W keeps that.
    expect(scaleFor(power([100, 409]), view, { max: 800, interval: 200 }, false)).toBeNull()
    expect(scaleFor(power([100, 409]), view, { max: 1000, interval: 250 }, false)).toEqual({ max: 600, interval: 200 })
    expect(scaleFor(power([100, 200, 480, 90]), view, { max: 600, interval: 200 }, false)).toBeNull()
  })
  it('holds while zooming in or dragging, so it doesn\u2019t jump about', () => {
    const current = { max: 2000, interval: 500 }
    expect(scaleFor(power([100, 200]), view, current, false, 'hold')).toBeNull()
  })
  it('still grows when held, rather than run the line off the top', () => {
    expect(scaleFor(power([100, 2400]), view, { max: 2000, interval: 500 }, false, 'hold')).toEqual({ max: 3000, interval: 1000 })
  })
  it('holds a strip\u2019s too, as live or zoomed in, so it doesn\u2019t flip at the soft max', () => {
    expect(scaleFor(power([100, 1200]), view, { max: 3000, interval: 1000 }, true, 'hold')).toBeNull()
    expect(scaleFor(power([100, 1950]), view, { max: 3000, interval: 1000 }, true, 'hold')).toBeNull()
  })
  it('is 1900 W for a strip that draws less, so strips compare by eye', () => {
    expect(scaleFor(power([100, 200]), view, null, true)).toEqual({ max: 1900, interval: 500 })
    expect(scaleFor(power([2100]), view, null, true)?.max).toBeGreaterThan(2100)
  })
})

describe('statusRuns', () => {
  it('is each stretch of one status in view', () => {
    const data = power([1, 1, 1, 1, 1], SECOND, ['off', 'off', 'attract', null, 'attract'])
    expect(statusRuns(data, { from: T0 + SECOND, to: T0 + 5 * SECOND })).toEqual([
      { from: T0 + SECOND, to: T0 + 2 * SECOND, status: 'off' },
      { from: T0 + 2 * SECOND, to: T0 + 3 * SECOND, status: 'attract' },
      { from: T0 + 4 * SECOND, to: T0 + 5 * SECOND, status: 'attract' },
    ])
  })
})

describe('eventMarks', () => {
  const x = (at: number) => (at - T0) / SECOND
  const view = { from: T0, to: T0 + HOUR }
  it('marks each event in view at its moment', () => {
    const marks = eventMarks([{ at: T0 + 100 * SECOND, text: 'Dana rebooted this' }], view, x, T0 + HOUR)
    expect(marks).toEqual([{ x: 100, text: 'Dana rebooted this' }])
  })
  it('shares a label between events closer than 15 px, saying the newest', () => {
    const marks = eventMarks(
      [
        { at: T0 + 100 * SECOND, text: 'Dana turned this off' },
        { at: T0 + 110 * SECOND, text: 'Sam turned this on' },
        { at: T0 + 300 * SECOND, text: 'Dana rebooted this' },
      ],
      view,
      x,
      T0 + HOUR,
    )
    expect(marks.map((m) => m.text)).toEqual(['Sam turned this on, and 1 more', 'Dana rebooted this'])
  })
  it('shows none past three days, when they are every opening and closing', () => {
    expect(eventMarks([{ at: T0, text: 'x' }], { from: T0 - 4 * DAY, to: T0 }, x, T0)).toEqual([])
  })
  it('are shown, and so read, only for less than three days', () => {
    expect(showsEvents({ from: T0 - 2 * DAY, to: T0 })).toBe(true)
    expect(showsEvents({ from: T0 - 3 * DAY, to: T0 })).toBe(false)
  })
})

describe('a day at the museum', () => {
  it('begins at its own midnight on the days the clocks change', () => {
    expect(new Date(midnight('2026-11-01')).toISOString()).toBe('2026-11-01T05:00:00.000Z')
    expect(new Date(midnight('2027-03-14')).toISOString()).toBe('2027-03-14T06:00:00.000Z')
  })
  it('lasts until the next midnight: 25 hours when the clocks go back, 23 when they go forward', () => {
    expect(midnightAfter('2026-11-01') - midnight('2026-11-01')).toBe(25 * HOUR)
    expect(midnightAfter('2027-03-14') - midnight('2027-03-14')).toBe(23 * HOUR)
    expect(midnightAfter('2026-12-31')).toBe(midnight('2027-01-01'))
  })
})
