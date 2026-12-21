// A strip's power graph (docs/app-v2/power_graphs.md): its outlets stacked,
// with their total on top. The arithmetic shared with a game's graph is in
// ./power.ts.
import type { StripPower } from '@/api/schema'
import { type Power, type Readout, type View, SECOND, readout } from './power'

/** One outlet's stretch of power. */
export interface OutletSeries {
  plugId: number
  outlet: number | null
  power: Power
}

export function fromStripPower(wire: StripPower): OutletSeries[] {
  const start = Date.parse(wire.start)
  const readAt = Date.parse(wire.now)
  // By outlet number, the highest first: the stack builds up from the first, so
  // outlet 1 is on top, as it is at the top of the list beneath. By number, not
  // plug: a plug juice met late has a later id, not a later outlet.
  const byOutlet = [...wire.outlets].sort((a, b) => (b.outlet ?? 0) - (a.outlet ?? 0))
  return byOutlet.map((outlet) => ({
    plugId: outlet.plug_id,
    outlet: outlet.outlet,
    power: { start, step: wire.step * SECOND, avg: outlet.avg_watts, peak: outlet.peak_watts, status: null, readAt },
  }))
}

// The outlets of a strip don't report at the same instant.
const EDGE = 3

/**
 * The strip's total in each bucket. The newest few are left out until every
 * outlet has reported, or the top of the stack is ragged.
 */
export function stripTotal(outlets: readonly Power[]): (number | null)[] {
  const n = Math.max(0, ...outlets.map((o) => o.avg.length))
  let complete = n
  while (complete > n - EDGE && complete > 0 && outlets.some((o) => (o.avg[complete - 1] ?? null) === null)) complete--
  return Array.from({ length: n }, (_, i) => {
    if (i >= complete) return null
    let total: number | null = null
    for (const outlet of outlets) {
      const w = outlet.avg[i] ?? null
      if (w !== null) total = (total ?? 0) + w
    }
    return total
  })
}

/** The row beneath a strip's graph: as a game's, with its total on the right. */
export function stripReadout(outlets: readonly Power[], view: View, cursor: number | null, live: boolean, now: number): Readout | null {
  const first = outlets[0]
  if (!first) return null
  const total = stripTotal(outlets)
  const said = readout({ ...first, avg: total, peak: total, status: null }, view, cursor, live, now)
  if (said.watts === '–') return said
  return { ...said, wattsNote: cursor !== null || live ? 'total' : 'average total' }
}

/** What a strip's outlets' watts are, beside the graph: at a moment (pointed at, or now), or the view's average. */
export type ValuesShown = 'moment' | 'average'

export function valuesShown(cursor: number | null, live: boolean): ValuesShown {
  return cursor !== null || live ? 'moment' : 'average'
}
