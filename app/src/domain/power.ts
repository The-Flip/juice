// A power graph's arithmetic (docs/app-v2/power_graphs.md): which buckets to
// ask for, what the row beneath the graph says, the scale, the status bar and
// the event labels. Times are milliseconds; the API's are converted on arrival.
import type { MachinePower } from '@/api/schema'
import { type Status, statusLabel } from './status'

export const SECOND = 1000
export const MINUTE = 60 * SECOND
export const HOUR = 60 * MINUTE
export const DAY = 24 * HOUR

/** Nothing before this: juice's readings from before July 2026 can't be trusted. */
export const FIRST = Date.parse('2026-07-01T05:00:00Z')
/** The closest the graph zooms. */
export const SHORTEST = 2 * MINUTE
/** The spans "•••" offers, by name. `null` is everything since July. */
export const SPANS: readonly (readonly [string, number | null])[] = [
  ['1 hour', HOUR],
  ['6 hours', 6 * HOUR],
  ['1 day', DAY],
  ['1 week', 7 * DAY],
  ['1 month', 30 * DAY],
  ['All', null],
]
/** A strip's scale reaches this even when it draws less, so strips compare by eye. */
export const STRIP_SOFT_MAX = 1900

// The bucket sizes the API answers in (api_v2.md §7).
const STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400].map((s) => s * SECOND)
// The newest reading, while live, is the latest in this much.
const LATEST_WITHIN = 30 * SECOND
// Labels closer than this share one.
const LABEL_GAP_PX = 15

/** Where the graph is looking: `from` to `to`. */
export interface View {
  from: number
  to: number
}

/** A stretch of history. Bucket `i` begins `start + i * step`. */
export interface Power {
  start: number
  step: number
  avg: (number | null)[]
  peak: (number | null)[]
  /** Null for a strip's outlet, which has none. */
  status: (Status | null)[] | null
  /** When the server answered: the stream's readings after it are added to it. */
  readAt: number
}

/** One line of a graph: a game, or one of a strip's outlets. */
export interface Lane {
  key: string
  power: Power
  /** A strip's outlet's colour; a game is drawn in the ink. */
  colour?: string
}

/** A reading from the stream, as it came. */
export interface Sample {
  at: number
  watts: number | null
  status: Status | null
}

export function fromMachinePower(wire: MachinePower): Power {
  return {
    start: Date.parse(wire.start),
    step: wire.step * SECOND,
    avg: wire.avg_watts,
    peak: wire.peak_watts,
    status: wire.status,
    readAt: Date.parse(wire.now),
  }
}

/**
 * The bucket for a view `span` wide on `width` pixels: as fine as fits, so up
 * close every reading shows. Past three weeks, whole days, or the nights
 * would be all there is to see.
 */
export function stepFor(span: number, width: number): number {
  if (span > 21 * DAY) return DAY
  return STEPS.find((step) => span / step <= width * 1.01) ?? DAY
}

/** What to ask for to show `view`: a margin either side, to move into without waiting. */
export function readRange(view: View, now: number): { start: number; end: number } {
  const margin = (view.to - view.from) * 0.75
  return { start: Math.max(FIRST, view.from - margin), end: Math.min(now + SECOND, view.to + margin) }
}

/**
 * Whether `have` lacks what `view` needs at `step`, so it has to be read again.
 * While `live`, also once the stream has added half a view to it: what the
 * stream adds is redone every second, so it has to stay small.
 */
export function needsRead(have: Power | null, view: View, step: number, live = false): boolean {
  if (have === null || have.step !== step) return true
  const span = view.to - view.from
  if (live && have.readAt < view.to - span / 2) return true
  const end = have.start + have.avg.length * step
  const wantFrom = Math.max(FIRST, view.from - span * 0.2)
  const wantTo = Math.min(have.readAt, view.to + span * 0.2)
  return have.start > wantFrom + step || end < wantTo - step
}

/** The longest a read of the graph is waited for before it has failed. */
export const SLOWEST_READ = 20 * SECOND

/**
 * `power` with the stream's readings since it was read, to `until` (now,
 * while the stream is live): a bucket for each stretch they fall in, and
 * between them the last one heard. What the server answered is left as it is.
 */
export function extend(power: Power, samples: readonly Sample[], until: number): Power {
  const index = (at: number) => Math.floor((at - power.start) / power.step)
  const first = power.avg.length
  // A stretch read in the past ends before now: nothing the stream says is in it.
  // A read of now ends when it was asked, which can be up to its deadline before it was answered.
  if (power.start + first * power.step < power.readAt - power.step - SLOWEST_READ) return power
  const last = index(until - 1)
  if (last < first) return power
  const avg = [...power.avg]
  const peak = [...power.peak]
  const status = power.status && [...power.status]
  // The stream says only what changed: until it does, what was last heard holds.
  // That is the newest bucket read, or a reading heard in it after it was read
  // (the floor's own, at `readAt`, for a game whose draw hasn't changed).
  let held: Sample | null = latest(power)
  const sums = new Map<number, { total: number; count: number; peak: number | null; last: Sample }>()
  for (const sample of samples) {
    const i = index(sample.at)
    if (i < first) {
      if (held === null || sample.at >= held.at) held = sample
      continue
    }
    const sum = sums.get(i) ?? { total: 0, count: 0, peak: null, last: sample }
    if (sample.watts !== null) {
      sum.total += sample.watts
      sum.count += 1
      sum.peak = Math.max(sum.peak ?? sample.watts, sample.watts)
    }
    sum.last = sample
    sums.set(i, sum)
  }
  for (let i = first; i <= last; i++) {
    const sum = sums.get(i)
    if (sum) {
      avg[i] = sum.count ? sum.total / sum.count : null
      peak[i] = sum.peak
      held = sum.last
    } else {
      avg[i] = peak[i] = held?.watts ?? null
    }
    if (status) status[i] = held?.status ?? null
  }
  return { ...power, avg, peak, status }
}

/** The newest bucket read, as a reading: what holds until the stream says otherwise. */
function latest(power: Power): Sample | null {
  const i = power.avg.length - 1
  if (i < 0) return null
  return { at: power.start + i * power.step, watts: power.avg[i] ?? null, status: power.status?.[i] ?? null }
}

const TZ = 'America/Chicago'
const format = (options: Intl.DateTimeFormatOptions) => {
  const f = new Intl.DateTimeFormat('en-US', { timeZone: TZ, ...options })
  // Newer ICU puts a narrow no-break space before AM/PM; plain text reads the same.
  return (at: number) => f.format(at).replace(/ /g, ' ')
}
const clock = format({ hour: 'numeric', minute: '2-digit' })
const clockSeconds = format({ hour: 'numeric', minute: '2-digit', second: '2-digit' })
const dayName = format({ weekday: 'short', month: 'short', day: 'numeric' })
const monthDay = format({ month: 'short', day: 'numeric' })
const dateKey = format({ year: 'numeric', month: '2-digit', day: '2-digit' })

/** "4.3 W", "182 W", "1.45 kW". */
export function wattsText(watts: number): string {
  if (watts >= 1000) return `${(watts / 1000).toFixed(2)} kW`
  if (watts >= 0.05 && watts < 10) return `${watts.toFixed(1)} W`
  return `${Math.round(watts)} W`
}

/** The row beneath the graph: when, on the left, and the watts then, on the right. */
export interface Readout {
  when: string
  whenNote: string
  watts: string
  wattsNote: string
}

/**
 * What the row beneath the graph says: the moment pointed at; else, while
 * live, the newest reading; else the average of what is in view.
 */
export function readout(power: Power, view: View, cursor: number | null, live: boolean, now: number): Readout {
  const { step } = power
  const watts = wattsShown(power, view, cursor, live)
  const i = bucketShown(power, cursor, live)
  const status = i === null ? null : (power.status?.[i] ?? null)
  let when: string
  let whenNote: string
  if (cursor !== null) {
    if (step === DAY) {
      when = dayName(cursor)
      whenNote = 'average that day'
    } else {
      when = (step < MINUTE ? clockSeconds : clock)(cursor)
      whenNote = dayName(cursor)
    }
  } else if (live) {
    if (step === DAY) {
      when = 'Today so far'
      whenNote = 'average'
    } else if (step > MINUTE) {
      when = `Last ${step < HOUR ? `${step / MINUTE} min` : `${step / HOUR} h`}`
      whenNote = 'average'
    } else {
      when = clockSeconds(now)
      whenNote = dayName(now)
    }
  } else {
    const last = view.to - 1
    const oneDay = dateKey(view.from) === dateKey(last)
    if (oneDay && view.to - view.from >= DAY - HOUR) {
      when = dayName(view.from)
      whenNote = 'average'
    } else if (oneDay) {
      when = `${clock(view.from).replace(/ [AP]M/, '')}–${clock(view.to)}`
      whenNote = `${dayName(view.from)}, average`
    } else {
      when = `${monthDay(view.from)} – ${monthDay(last)}`
      whenNote = 'average'
    }
  }
  if (watts === null) return { when, whenNote, watts: '–', wattsNote: 'no reading' }
  return { when, whenNote, watts: wattsText(watts), wattsNote: status ? statusLabel(status) : 'average' }
}

/**
 * The bucket the number beneath the graph is about: the moment pointed at,
 * or while live the newest with a reading; null when it is the view's average.
 */
function bucketShown(power: Power, cursor: number | null, live: boolean): number | null {
  const last = power.avg.length - 1
  // A moment outside what was read has no reading yet, not the nearest one read.
  if (cursor !== null) return Math.floor((cursor - power.start) / power.step)
  if (!live) return null
  const oldest = Math.max(0, last - Math.ceil(LATEST_WITHIN / power.step))
  let i = last
  while (i > oldest && power.avg[i] === null) i--
  return i
}

/** The watts beneath the graph: at the moment pointed at; else, while live, the newest; else the view's average. */
export function wattsShown(power: Power, view: View, cursor: number | null, live: boolean): number | null {
  const i = bucketShown(power, cursor, live)
  if (i !== null) return power.avg[i] ?? null
  const index = (at: number) => Math.floor((at - power.start) / power.step)
  const within = (i: number) => Math.min(Math.max(i, 0), power.avg.length)
  const shown = power.avg.slice(within(index(view.from)), within(index(view.to - 1) + 1)).filter((w) => w !== null)
  return shown.length ? shown.reduce((a, b) => a + b, 0) / shown.length : null
}

export interface Scale {
  max: number
  interval: number
}

/**
 * The scale for what is in view, or null to keep `current`. `fit` (after
 * zooming out, and as a live graph moves) fits what is in view, but doesn't
 * jump while that still fills most of the height; `hold` (zooming in,
 * dragging) keeps the scale unless the line would run off the top.
 */
export function scaleFor(power: Power, view: View, current: Scale | null, strip: boolean, mode: 'fit' | 'hold' = 'fit'): Scale | null {
  const from = Math.max(0, Math.floor((view.from - power.start) / power.step))
  const to = Math.min(power.avg.length, Math.ceil((view.to - power.start) / power.step))
  let most = 0
  for (let i = from; i < to; i++) most = Math.max(most, power.peak[i] ?? 0)
  let scale: Scale
  if (strip && most <= STRIP_SOFT_MAX) {
    scale = { max: STRIP_SOFT_MAX, interval: 500 }
  } else {
    const room = Math.max(10, most * 1.06)
    const interval = roundUp(room / 4)
    scale = { max: Math.ceil(room / interval) * interval, interval }
    if (!strip && current && scale.max <= current.max && scale.max >= current.max * 0.75) return null
  }
  // Held (live, zoomed in, dragged), it only grows, to keep the line on the graph.
  if (mode === 'hold' && current && scale.max <= current.max) return null
  return current && scale.max === current.max && scale.interval === current.interval ? null : scale
}

function roundUp(x: number): number {
  const power = 10 ** Math.floor(Math.log10(x))
  return ([1, 2, 2.5, 5, 10].find((m) => m * power >= x) ?? 10) * power
}

/** A stretch of one status, for the bar along the bottom of a game's graph. */
export interface StatusRun {
  from: number
  to: number
  status: Status
}

/** Each stretch of one status in view. A bucket with none is left out. */
export function statusRuns(power: Power, view: View): StatusRun[] {
  const statuses = power.status
  if (!statuses) return []
  const at = (i: number) => power.start + i * power.step
  const first = Math.max(0, Math.floor((view.from - power.start) / power.step))
  const end = Math.min(statuses.length, Math.ceil((view.to - power.start) / power.step))
  const runs: StatusRun[] = []
  for (let i = first; i < end; ) {
    const status = statuses[i]
    let j = i + 1
    while (j < end && statuses[j] === status) j++
    if (status) runs.push({ from: Math.max(view.from, at(i)), to: Math.min(view.to, at(j)), status })
    i = j
  }
  return runs
}

/** Whether a view this wide shows events, and so whether to read them. */
export function showsEvents(view: View): boolean {
  return view.to - view.from < 3 * DAY
}

/** Something done to the game, said as the game's page says it. */
export interface GraphEvent {
  at: number
  text: string
}

export interface EventMark {
  x: number
  text: string
}

/**
 * A label for each event in view, at `x(at)`. Events closer than 15 px share
 * one, saying the newest. None past three days: they would be every opening
 * and closing of the museum.
 */
export function eventMarks(events: readonly GraphEvent[], view: View, x: (at: number) => number, now: number): EventMark[] {
  if (!showsEvents(view)) return []
  const groups: { x: number; texts: string[] }[] = []
  for (const event of [...events].sort((a, b) => a.at - b.at)) {
    if (event.at < view.from || event.at > Math.min(view.to, now)) continue
    const at = x(event.at)
    const last = groups.at(-1)
    if (last && at - last.x < LABEL_GAP_PX) last.texts.push(event.text)
    else groups.push({ x: at, texts: [event.text] })
  }
  return groups.map(({ x: at, texts }) => {
    const newest = texts[texts.length - 1] ?? ''
    return { x: at, text: texts.length > 1 ? `${newest}, and ${texts.length - 1} more` : newest }
  })
}

/** The time axis's labels: dates far out, times up close, a date at midnight. */
export function axisLabel(at: number, span: number): string {
  if (span > 4 * DAY) return monthDay(at)
  if (span < 10 * MINUTE) return clockSeconds(at).replace(/(:00)? [AP]M/, '')
  return clock(at) === '12:00 AM' ? monthDay(at) : clock(at).replace(':00', '')
}

/** Midnight at the museum on `day` (YYYY-MM-DD), for "go to a day". */
export function midnight(day: string): number {
  // The museum's clock at `at`, read as if it were UTC: the offset is the difference.
  const wall = (at: number) => {
    const parts = wallParts.formatToParts(at)
    const part = (type: Intl.DateTimeFormatPartTypes) => Number(parts.find((p) => p.type === type)?.value)
    return Date.UTC(part('year'), part('month') - 1, part('day'), part('hour'), part('minute'), part('second'))
  }
  // The offset at midnight itself, which is not the one at noon on the days the clocks change.
  const utc = Date.parse(`${day}T00:00:00Z`)
  let at = utc
  for (let k = 0; k < 2; k++) at = utc - (wall(at) - at)
  return at
}
const wallParts = new Intl.DateTimeFormat('en-US', {
  timeZone: TZ,
  hourCycle: 'h23',
  year: 'numeric',
  month: 'numeric',
  day: 'numeric',
  hour: 'numeric',
  minute: 'numeric',
  second: 'numeric',
})

/** The midnight that ends `day`: 23 or 25 hours after it begins when the clocks change. */
export function midnightAfter(day: string): number {
  const next = new Date(Date.parse(`${day}T00:00:00Z`) + DAY).toISOString().slice(0, 10)
  return midnight(next)
}

/** `at`'s day at the museum, as YYYY-MM-DD: the date input's value. */
export function dayOf(at: number): string {
  const [month, day, year] = dateKey(at).split('/')
  return `${year}-${month}-${day}`
}
