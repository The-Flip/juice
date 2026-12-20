import { describe, expect, it } from 'vitest'
import type { StripPower } from '@/api/schema'
import { HOUR, SECOND, type Power } from './power'
import { wattsShown } from './power'
import { fromStripPower, stripReadout, stripTotal, valuesShown } from './stripPower'
import { outletColour, outletThenText } from './strips'

const T0 = Date.parse('2026-12-20T18:00:00Z') // noon at the museum

function power(avg: (number | null)[]): Power {
  return { start: T0, step: SECOND, avg, peak: avg, status: null, readAt: T0 + avg.length * SECOND }
}

describe('fromStripPower', () => {
  it('is a stretch of power for each outlet, stacked from outlet 6 up, so outlet 1 is on top like the list below', () => {
    const wire: StripPower = {
      device_id: 'D1',
      start: '2026-12-20T18:00:00+00:00',
      step: 60,
      now: '2026-12-20T18:02:00+00:00',
      detailed_from: null,
      outlets: [
        { plug_id: 7, outlet: 1, alias: 'M0021', machine: { asset_id: 'M0021', name: 'Comet' }, avg_watts: [10, 20], peak_watts: [11, 21] },
        { plug_id: 8, outlet: 2, alias: 'Sign', machine: null, avg_watts: [5, null], peak_watts: [5, null] },
      ],
    }
    const got = fromStripPower(wire)
    expect(got.map((o) => o.plugId)).toEqual([8, 7])
    // By outlet number, whatever order the plugs came in.
    expect(fromStripPower({ ...wire, outlets: [...wire.outlets].reverse() }).map((o) => o.outlet)).toEqual([2, 1])
    expect(got[0]?.power).toEqual({ start: T0, step: 60 * SECOND, avg: [5, null], peak: [5, null], status: null, readAt: T0 + 2 * 60 * SECOND })
  })
})

describe('outletColour', () => {
  it('follows the outlet, never its place in a list, so a colour always means the same outlet', () => {
    expect(outletColour(1)).toBe('var(--series-1)')
    expect(outletColour(6)).toBe('var(--series-6)')
    expect(outletColour(null)).toBe('var(--series-1)')
  })
})

describe('stripTotal', () => {
  it('adds the outlets up, an outlet with no reading counting nothing', () => {
    expect(stripTotal([power([10, 20, 30, 40, 50]), power([1, null, 3, 4, 5])])).toEqual([11, 20, 33, 44, 55])
  })
  it('leaves the newest few seconds out until every outlet has reported, or the edge is ragged', () => {
    expect(stripTotal([power([10, 20, 30, 40, 50]), power([1, 2, 3, null, null])])).toEqual([11, 22, 33, null, null])
  })
  it('is no reading where no outlet has one', () => {
    expect(stripTotal([power([null, 20, 1, 1, 1]), power([null, 2, 1, 1, 1])])).toEqual([null, 22, 2, 2, 2])
  })
})

describe('valuesShown', () => {
  it('is a moment when one is pointed at or live, else the view\u2019s average', () => {
    expect(valuesShown(T0, false)).toBe('moment')
    expect(valuesShown(null, true)).toBe('moment')
    expect(valuesShown(null, false)).toBe('average')
  })
})

describe('wattsShown', () => {
  const p = power([10, 20, 30, 40])
  const view = { from: T0, to: T0 + 4 * SECOND }
  it('is the reading at the moment pointed at', () => {
    expect(wattsShown(p, view, T0 + 1500, false)).toBe(20)
  })
  it('is the newest reading while live', () => {
    expect(wattsShown(p, view, null, true)).toBe(40)
  })
  it('is the average of the view otherwise', () => {
    expect(wattsShown(p, view, null, false)).toBe(25)
  })
})

describe('stripReadout', () => {
  const outlets = [power([100, 200]), power([50, 50])]
  it('says the total, live or at a moment', () => {
    const got = stripReadout(outlets, { from: T0, to: T0 + 2 * SECOND }, null, true, T0 + 2 * SECOND)
    expect(got).toMatchObject({ watts: '250 W', wattsNote: 'total' })
  })
  it('says the average total away from now', () => {
    const got = stripReadout(outlets, { from: T0, to: T0 + 2 * SECOND }, null, false, T0 + HOUR)
    expect(got).toMatchObject({ watts: '200 W', wattsNote: 'average total' })
  })
})

describe('outletThenText', () => {
  it('is the watts at the moment, or a dash for none', () => {
    expect(outletThenText(181.6, 'moment')).toEqual({ watts: '182 W', note: 'then' })
    expect(outletThenText(null, 'moment')).toEqual({ watts: '–', note: 'then' })
  })
  it('says an average is one', () => {
    expect(outletThenText(40, 'average')).toEqual({ watts: '40 W', note: 'average' })
  })
})
