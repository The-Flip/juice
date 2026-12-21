// The drawing behind the power graphs: ECharts, our own touch handling, and a
// canvas over it for a game's status bar and event labels and the cursor. A
// game's graph has one lane; a strip's, one per outlet, stacked. Loaded
// only when a graph is shown (docs/app-v2/power_graphs.md says why each part
// is the way it is). The arithmetic is in src/domain/power.ts.
import { LineChart } from 'echarts/charts'
import { DataZoomComponent, GridComponent } from 'echarts/components'
import * as echarts from 'echarts/core'
import { CanvasRenderer } from 'echarts/renderers'
import {
  DAY,
  FIRST,
  type GraphEvent,
  type Lane,
  type Power,
  type Readout,
  type Sample,
  type Scale,
  SHORTEST,
  SPANS,
  type View,
  axisLabel,
  dayOf,
  eventMarks,
  extend,
  midnight,
  midnightAfter,
  needsRead,
  readRange,
  readout,
  scaleFor,
  showsEvents,
  wattsShown,
  statusRuns,
  stepFor,
} from '@/domain/power'
import { statusColour } from '@/domain/status'
import { type ValuesShown, stripReadout, stripTotal, valuesShown } from '@/domain/stripPower'

echarts.use([LineChart, GridComponent, DataZoomComponent, CanvasRenderer])

/** What the row beneath the graph and its controls show. */
export interface GraphState {
  readout: Readout | null
  /** Showing now, with no moment picked: the number is the newest reading. */
  live: boolean
  /** Which of `SPANS` is showing, or 'near' (a second a pixel), or null. */
  span: string | null
  /** The near span, as a button says it ("6 min"). */
  near: string
  /** The day in the middle of the view, for the date input. */
  day: string
  /** The end of the time showing. */
  end: number
  /** Whether the view is narrow enough to show events, and so to read them. */
  showsEvents: boolean
  /** A strip's: each outlet's watts as the row beneath says its total, by lane key. */
  values: ReadonlyMap<string, number | null>
  /** Whether `values` are at a moment or the view's average. */
  valuesShown: ValuesShown
  /** Why the graph couldn't be read, or null. */
  problem: string | null
}

export interface GraphOptions {
  chart: HTMLElement
  overlay: HTMLCanvasElement
  read: (start: number, end: number, step: number) => Promise<Lane[]>
  /** A strip's outlets, stacked with their total on top, or a game's one lane. */
  stacked: boolean
  /** The browser's clock. The graph keeps the server's, by how far apart they were at the last read. */
  now: () => number
  /**
   * A lane's game's reading as the floor has it now, or null for an outlet
   * with no game. The stream sends a game only when it changes, so a steady
   * game's is heard once, before the graph read.
   */
  current: (key: string) => Omit<Sample, 'at'> | null
  onState: (state: GraphState) => void
}

export interface Graph {
  earlier: () => void
  later: () => void
  goLive: () => void
  showSpan: (name: string) => void
  goToDay: (day: string) => void
  /** A key pressed on the graph's slider: whether it was the graph's. */
  key: (key: string) => boolean
  /** Show the same span ending at `end`. */
  endAt: (end: number) => void
  setEvents: (events: readonly GraphEvent[]) => void
  /** A reading from the stream for a lane's game, as it arrives. */
  hear: (key: string, reading: Omit<Sample, 'at'>) => void
  /**
   * Whether the stream is up: while it is, what it last said holds until now.
   * Down, it holds only until `since`, the last tick; back up, the graph reads
   * what it missed.
   */
  setStreamLive: (live: boolean, since: number | null) => void
  destroy: () => void
}

// The plot within the chart, in pixels; under a game's, the status bar.
const LEFT = 46
const RIGHT = 10
const TOP = 8
const BAR = 8
// Between the plot's 0 W and the bar, or a game drawing nothing merges into an Off bar.
const GAP = 4
const LABELS = 22
// Outlets with no game are not on the stream: a live strip reads again this often.
const STRIP_REREAD = 15_000

const css = (value: string) => {
  const name = /^var\((--[\w-]+)\)$/.exec(value)?.[1]
  return name ? getComputedStyle(document.documentElement).getPropertyValue(name).trim() : value
}

export function createGraph({ chart: el, overlay, read, stacked, now: clock, current, onState }: GraphOptions): Graph {
  const LANES = stacked ? 2 : GAP + BAR + 2
  // The buckets are the server's time and the stream's readings the browser's:
  // a phone's clock a few seconds out would put the live edge in the wrong place.
  let skew = 0
  const now = () => clock() + skew
  const chart = echarts.init(el)
  const pen = overlay.getContext('2d')
  const width = () => Math.max(1, el.clientWidth - LEFT - RIGHT)
  const near = () => width() * 1000 // a pixel a second: every reading shows
  let view: View = { from: now() - near(), to: now() }
  let live = true
  let data: Lane[] | null = null
  let shown: Lane[] | null = null
  // The newest read's: every lane's shares it.
  let frame: Power | null = null
  let samples = new Map<string, Sample[]>()
  // While the stream is down, since when: what it last said holds only until then.
  let streamDownAt: number | null = null
  // Back after being down: what it missed is read again before anything holds past it.
  let reconnected = false
  let events: readonly GraphEvent[] = []
  let scale: Scale | null = null
  let problem: string | null = null
  let reading: { step: number; start: number; end: number } | null = null
  // The moment being read: one tapped ({at}) or the mouse's place ({x}).
  let cursor: { at: number } | { x: number } | null = null
  let destroyed = false

  const span = () => view.to - view.from
  const plotLeft = () => el.getBoundingClientRect().left + LEFT
  const timeAt = (clientX: number) => view.from + ((clientX - plotLeft()) / width()) * span()
  const xOf = (at: number) => LEFT + ((at - view.from) / span()) * width()
  const cursorAt = () => {
    if (cursor === null) return null
    const at = 'at' in cursor ? cursor.at : timeAt(cursor.x)
    if (at < view.from - 1000 || at > view.to + 1000) return null
    // A finger just outside the plot means its edge.
    return Math.min(Math.max(at, view.from), view.to - 1)
  }

  const ink = () => css('var(--foreground)')
  function setup() {
    const muted = css('var(--muted-foreground)')
    chart.setOption({
      animation: false,
      textStyle: { fontFamily: 'inherit' },
      grid: { left: LEFT, right: RIGHT, top: TOP, bottom: LABELS + LANES },
      xAxis: {
        type: 'time',
        min: FIRST,
        max: now(),
        axisLabel: { color: muted, hideOverlap: true, margin: LANES + 6, formatter: (at: number) => axisLabel(at, span()) },
        axisLine: { show: false },
        axisTick: { show: false },
        splitLine: { show: false },
      },
      yAxis: {
        type: 'value',
        min: 0,
        axisLabel: { color: muted, formatter: (w: number) => (w >= 1000 ? `${w / 1000} kW` : `${w} W`) },
        splitLine: { lineStyle: { color: css('var(--border)') } },
      },
      dataZoom: [
        {
          type: 'inside',
          filterMode: 'none',
          startValue: view.from,
          endValue: view.to,
          minValueSpan: SHORTEST,
          zoomOnMouseWheel: true,
          moveOnMouseMove: true,
          preventDefaultMouseMove: false,
          throttle: 0,
        },
      ],
    })
  }

  /** `read`: a read just landed, the one a zoom out may be waiting on to fit. */
  function draw(read = false) {
    if (data === null || frame === null) return
    const until = Math.max(frame.readAt, streamDownAt ?? now())
    shown = data.map((lane) => ({ ...lane, power: extend(lane.power, samples.get(lane.key) ?? [], until) }))
    const { start, step } = frame
    const at = (i: number) => start + (i + 0.5) * step
    const base = { type: 'line', symbol: 'none', step: step === DAY ? 'middle' : false, silent: true }
    const game = shown[0]
    if (stacked) {
      const total = stripTotal(shown.map((lane) => lane.power))
      const bg = css('var(--background)')
      chart.setOption(
        {
          series: [
            // A hairline of the page between the outlets, so their colours never touch.
            ...shown.map((lane) => ({
              ...base,
              id: lane.key,
              stack: 'outlets',
              areaStyle: { color: css(lane.colour ?? 'var(--foreground)'), opacity: 0.9 },
              lineStyle: { width: 1, color: bg },
              data: lane.power.avg.map((w, i) => [at(i), total[i] === null ? null : (w ?? 0)]),
            })),
            { ...base, id: 'total', z: 5, lineStyle: { width: 2, color: ink() }, data: total.map((w, i) => [at(i), w]) },
          ],
        },
        { replaceMerge: ['series'] },
      )
    } else if (game) {
      chart.setOption({
        series: [
          { ...base, id: 'peak', lineStyle: { width: 1, color: ink(), opacity: 0.35 }, data: game.power.peak.map((w, i) => [at(i), w]) },
          {
            ...base,
            id: 'avg',
            areaStyle: { color: ink(), opacity: 0.08 },
            lineStyle: { width: 2, color: ink() },
            data: game.power.avg.map((w, i) => [at(i), w]),
          },
        ],
      })
    }
    rescale(read && fitOnRead ? 'fit' : 'hold')
    if (read) fitOnRead = false
    tell()
    paint()
  }

  // Zooming out, or a jump to a span or a day, fits the scale, again when the
  // read for it lands; anything else holds it (growing only to keep the line
  // on the graph): zooming in, dragging, Live, and time passing.
  let fitOnRead = true
  // What the scale fits: a game's peaks, or a strip's total.
  function scaled(): Power | null {
    const first = shown?.[0]
    if (!shown || !first) return null
    if (!stacked) return first.power
    const total = stripTotal(shown.map((lane) => lane.power))
    return { ...first.power, avg: total, peak: total }
  }
  function rescale(mode: 'fit' | 'hold') {
    const power = scaled()
    if (power === null) return
    const next = scaleFor(power, view, scale, stacked, mode)
    if (next === null) return
    scale = next
    chart.setOption({ yAxis: { max: next.max, interval: next.interval } })
  }

  function paint() {
    if (!pen) return
    const w = el.clientWidth
    const h = el.clientHeight
    const dpr = window.devicePixelRatio || 1
    if (overlay.width !== Math.round(w * dpr) || overlay.height !== Math.round(h * dpr)) {
      overlay.width = Math.round(w * dpr)
      overlay.height = Math.round(h * dpr)
    }
    pen.setTransform(dpr, 0, 0, dpr, 0, 0)
    pen.clearRect(0, 0, w, h)
    const right = w - RIGHT
    const bottom = h - LABELS - LANES
    const fg = ink()
    const bg = css('var(--background)')
    const game = stacked ? null : shown?.[0]
    if (game) {
      for (const run of statusRuns(game.power, view)) {
        const x0 = Math.max(LEFT, xOf(run.from))
        const x1 = Math.min(right, xOf(run.to))
        pen.fillStyle = css(statusColour(run.status))
        pen.fillRect(x0, bottom + GAP, Math.max(0.5, x1 - x0), BAR)
      }
    }
    pen.font = '12px system-ui, sans-serif'
    pen.lineJoin = 'round'
    for (const { x, text } of eventMarks(events, view, xOf, now())) {
      pen.strokeStyle = fg
      pen.lineWidth = 1
      pen.setLineDash([3, 3])
      pen.beginPath()
      pen.moveTo(Math.round(x) + 0.5, TOP)
      pen.lineTo(Math.round(x) + 0.5, bottom)
      pen.stroke()
      pen.setLineDash([])
      pen.save()
      pen.translate(x - LEFT < 16 ? x + 13 : x - 4, TOP + 2)
      pen.rotate(-Math.PI / 2)
      pen.textAlign = 'right'
      pen.strokeStyle = bg
      pen.lineWidth = 4
      pen.strokeText(text, 0, 0, bottom - TOP - 6)
      pen.fillStyle = fg
      pen.fillText(text, 0, 0, bottom - TOP - 6)
      pen.restore()
    }
    const at = cursorAt()
    if (at !== null) {
      const x = Math.round(xOf(at)) + 0.5
      pen.strokeStyle = fg
      pen.lineWidth = 1
      pen.beginPath()
      pen.moveTo(x, TOP)
      pen.lineTo(x, bottom + LANES)
      pen.stroke()
    }
  }
  chart.on('rendered', paint)

  function spanName(): string | null {
    if (Math.abs(span() / near() - 1) < 0.02) return 'near'
    const all = now() - FIRST
    return SPANS.find(([, s]) => Math.abs(span() / (s ?? all) - 1) < 0.02)?.[0] ?? null
  }

  function tell() {
    const isLive = live && cursorAt() === null
    const at = cursorAt()
    const lanes = shown ?? []
    const game = lanes[0]
    onState({
      readout: stacked
        ? stripReadout(
            lanes.map((lane) => lane.power),
            view,
            at,
            live,
            now(),
          )
        : game
          ? readout(game.power, view, at, live, now())
          : null,
      values: new Map(stacked ? lanes.map((lane) => [lane.key, wattsShown(lane.power, view, at, live)]) : []),
      valuesShown: valuesShown(at, live),
      live: isLive,
      span: spanName(),
      near: `${Math.round(near() / 60_000)} min`,
      day: dayOf((view.from + view.to) / 2),
      end: view.to - skew,
      showsEvents: showsEvents(view),
      problem,
    })
  }

  // A read that failed is tried again after 2 s, then 4, 8, up to 30, and nothing reads before then.
  let failures = 0
  let retryAt = 0
  let retry: ReturnType<typeof setTimeout> | undefined
  async function load() {
    if (clock() < retryAt) return
    const step = stepFor(span(), width())
    // One read at a time at a step: a live graph moves every second, and a newer
    // read would otherwise replace a slow one before it could answer or fail.
    if (reading?.step === step) return
    // A live strip's outlets with no game are heard only by reading.
    // Not more often than a bucket: at a day's step, a read every 15 s moves nothing.
    const stale = stacked && live && frame !== null && now() - frame.readAt > Math.max(STRIP_REREAD, step)
    if (!reconnected && !stale && problem === null && !needsRead(frame, view, step, live)) return
    const { start, end } = readRange(view, now())
    const asked = { step, start, end }
    reading = asked
    try {
      const got = await read(start, end, step)
      if (destroyed || reading !== asked) return
      const first = got[0]
      // Tried again, as slowly as a failure: the page only shows a graph of something.
      if (!first) throw new Error('nothing on it to graph')
      reading = null
      problem = null
      failures = 0
      frame = first.power
      skew = frame.readAt - clock()
      data = got
      if (reconnected) {
        reconnected = false
        streamDownAt = null
      }
      const readAt = frame.readAt
      samples = new Map(
        got.map((lane) => {
          const heard = current(lane.key)
          // What was heard after the read's last bucket, such as while a slow read was on its way.
          const end = lane.power.start + lane.power.avg.length * lane.power.step
          const since = (samples.get(lane.key) ?? []).filter((s) => s.at >= end)
          return [lane.key, [...(heard ? [{ ...heard, at: readAt }] : []), ...since].sort((a, b) => a.at - b.at)]
        }),
      )
      draw(true)
      // The view may have moved on while this read was under way, past what it asked for.
      soon()
    } catch (error) {
      if (destroyed || reading !== asked) return
      reading = null
      const wait = Math.min(30, 2 ** ++failures)
      problem = `Couldn’t read the graph (${error instanceof Error ? error.message : String(error)}). Trying again in ${wait} s.`
      retryAt = clock() + wait * 1000
      clearTimeout(retry)
      retry = setTimeout(() => void load(), wait * 1000)
      tell()
    }
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  const soon = () => {
    clearTimeout(timer)
    timer = setTimeout(() => void load(), 90)
  }

  /**
   * Move the graph. `quiet`: ECharts already has. `scaling`: how the scale
   * takes it; by default, as a zoom out (fit) or a zoom in or drag (hold).
   */
  function show(from: number, to: number, quiet = false, scaling?: 'fit' | 'hold') {
    const before = span()
    const end = now()
    const s = Math.min(Math.max(to - from, SHORTEST), end - FIRST)
    if (to >= end - s * 0.01) to = end
    to = Math.min(to, end)
    from = to - s
    if (from < FIRST) {
      from = FIRST
      to = from + s
    }
    live = to >= end - 1000
    view = { from, to }
    const mode = scaling ?? (span() > before * 1.001 ? 'fit' : 'hold')
    fitOnRead = mode === 'fit'
    if (!quiet) chart.dispatchAction({ type: 'dataZoom', startValue: from, endValue: to }, { silent: true })
    if (cursor && 'at' in cursor && cursorAt() === null) cursor = null
    rescale(mode)
    tell()
    paint()
    soon()
  }
  chart.on('datazoom', () => {
    const option = chart.getOption() as { dataZoom: { startValue?: number; endValue?: number }[] }
    const zoom = option.dataZoom[0]
    if (zoom?.startValue != null && zoom.endValue != null) show(zoom.startValue, zoom.endValue, true)
  })

  const listeners: [EventTarget, string, EventListener, AddEventListenerOptions | undefined][] = []
  const listen = <E extends Event>(target: EventTarget, name: string, fn: (e: E) => void, options?: AddEventListenerOptions) => {
    target.addEventListener(name, fn as EventListener, options)
    listeners.push([target, name, fn as EventListener, options])
  }

  listen<PointerEvent>(el, 'pointermove', (e) => {
    if (e.pointerType !== 'mouse') return
    const inside = e.clientX >= plotLeft() && e.clientX <= plotLeft() + width()
    cursor = inside ? { x: e.clientX } : null
    tell()
    paint()
  })
  listen<PointerEvent>(el, 'pointerleave', (e) => {
    if (e.pointerType !== 'mouse') return
    cursor = null
    tell()
    paint()
  })
  // A trackpad's sideways swipe moves; up and down zooms (ECharts does that).
  listen<WheelEvent>(
    el,
    'wheel',
    (e) => {
      if (Math.abs(e.deltaX) <= Math.abs(e.deltaY)) return
      e.preventDefault()
      e.stopPropagation()
      const d = (e.deltaX / width()) * span()
      show(view.from + d, Math.min(view.to + d, now()))
    },
    { capture: true, passive: false },
  )

  // Touch is handled here and ECharts never sees it. Its pinch zooms 10% per
  // event however far the fingers moved, and it misses `touchcancel`, so after
  // the page has scrolled it thinks a finger is still dragging.
  type Hold = { n: number; mid: number; gap: number }
  let touch: (Hold & { at: number; span: number; moved: boolean; trail: [number, number][] }) | null = null
  let coast = 0
  const hold = (e: TouchEvent): Hold => {
    const xs = [...e.touches]
      .slice(0, 2)
      .map((t) => (t.clientX - plotLeft()) / width())
      .sort((a, b) => a - b)
    const mid = xs.reduce((a, b) => a + b, 0) / xs.length
    const [a = 0, b = a] = xs
    return { n: xs.length, mid, gap: xs.length > 1 ? Math.max(b - a, 0.05) : 1 }
  }
  const grab = (e: TouchEvent) => {
    const h = hold(e)
    touch = { ...h, at: view.from + h.mid * span(), span: span(), moved: h.n > 1, trail: [] }
  }
  const touchOptions = { capture: true, passive: false }
  listen<TouchEvent>(
    el,
    'touchstart',
    (e) => {
      e.stopPropagation()
      cancelAnimationFrame(coast)
      grab(e)
    },
    touchOptions,
  )
  listen<TouchEvent>(
    el,
    'touchmove',
    (e) => {
      e.stopPropagation()
      if (!touch) return
      const h = hold(e)
      if (!touch.moved && Math.abs(h.mid - touch.mid) * width() < 6) return
      touch.moved = true
      if (e.cancelable) e.preventDefault()
      const s = Math.min(Math.max((touch.span * touch.gap) / h.gap, SHORTEST), now() - FIRST)
      const from = touch.at - h.mid * s
      touch.trail = [...touch.trail.filter((q) => e.timeStamp - q[0] < 150), [e.timeStamp, h.mid]]
      show(from, from + s)
    },
    touchOptions,
  )
  listen<TouchEvent>(
    el,
    'touchend',
    (e) => {
      e.stopPropagation()
      if (e.touches.length) {
        grab(e) // one of two fingers lifted: carry on with the other
        return
      }
      if (touch && !touch.moved) {
        // A tap reads the graph there; another tap on the line puts it away.
        // Without preventDefault the browser follows with a mouse click.
        e.preventDefault()
        const x = e.changedTouches[0]?.clientX ?? 0
        const old = cursorAt()
        const again = old !== null && Math.abs(plotLeft() + xOf(old) - LEFT - x) < 14
        cursor = again ? null : { at: timeAt(x) }
        tell()
        paint()
      }
      const trail = touch?.n === 1 && touch.moved ? touch.trail : []
      touch = null
      const first = trail[0]
      const final = trail[trail.length - 1]
      if (trail.length < 2 || !first || !final) return
      const [t0, x0] = first
      const [t1, x1] = final
      // A flick coasts, slowing.
      let speed = e.timeStamp - t1 < 100 ? (x1 - x0) / Math.max(t1 - t0, 1) : 0 // widths per ms
      let last = performance.now()
      const glide = (t: number) => {
        const dt = Math.min(t - last, 50)
        last = t
        const d = speed * Math.max(dt, 0) * span()
        speed *= Math.exp(-dt / 325)
        if (Math.abs(speed) < 0.00005) return
        show(view.from - d, view.to - d)
        if (!live && view.from > FIRST) coast = requestAnimationFrame(glide)
      }
      if (Math.abs(speed) > 0.0004) coast = requestAnimationFrame(glide)
    },
    touchOptions,
  )
  listen<TouchEvent>(el, 'touchcancel', () => (touch = null), touchOptions)

  const move = (fraction: number) => show(view.from + fraction * span(), view.to + fraction * span())
  const zoom = (factor: number) => {
    const s = span() * factor
    if (live) show(view.to - s, view.to)
    else {
      const mid = (view.from + view.to) / 2
      show(mid - s / 2, mid + s / 2)
    }
  }
  const keys: Record<string, () => void> = {
    ArrowLeft: () => move(-0.25),
    ArrowDown: () => move(-0.25),
    ArrowRight: () => move(0.25),
    ArrowUp: () => move(0.25),
    '+': () => zoom(0.5),
    '=': () => zoom(0.5),
    '-': () => zoom(2),
  }

  const resize = new ResizeObserver(() => {
    const close = live && Math.abs(span() / near() - 1) < 0.5
    chart.resize()
    if (close) show(now() - near(), now(), false, 'hold')
    else paint()
    soon()
  })
  resize.observe(el)

  // The graph moves with time while live; it reads nothing to do so.
  const ticking = setInterval(() => {
    if (document.hidden || touch) return
    chart.setOption({ xAxis: { max: now() } })
    if (live) show(now() - span(), now(), false, 'hold')
    else chart.dispatchAction({ type: 'dataZoom', startValue: view.from, endValue: view.to }, { silent: true })
    if (data) draw()
  }, 1000)

  setup()
  void load()
  tell()

  return {
    earlier: () => {
      cursor = null
      move(-0.8)
    },
    later: () => {
      cursor = null
      move(0.8)
    },
    // Back to now, as close as it was up to a day; pressed again, back to a second a pixel.
    goLive: () => {
      cancelAnimationFrame(coast)
      const s = (live && cursor === null) || span() > DAY ? near() : span()
      cursor = null
      show(now() - s, now(), false, 'hold')
    },
    showSpan: (name) => {
      const s = name === 'near' ? near() : (SPANS.find(([n]) => n === name)?.[1] ?? now() - FIRST)
      const mid = cursorAt() ?? (view.from + view.to) / 2
      if (live) show(now() - s, now(), false, 'fit')
      else show(mid - s / 2, mid + s / 2, false, 'fit')
    },
    goToDay: (day) => {
      cursor = null
      const start = midnight(day)
      show(start, Math.min(midnightAfter(day), now()), false, 'fit')
    },
    key: (key) => {
      const act = keys[key]
      act?.()
      return act !== undefined
    },
    endAt: (end) => show(end + skew - span(), end + skew),
    setEvents: (next) => {
      events = next
      paint()
    },
    hear: (key, reading) => {
      const heard = samples.get(key)
      const sample = { ...reading, at: now() }
      // Before the first read, every reading is kept: that read keeps its own lanes' and drops the rest.
      if (!heard) {
        if (data === null) samples.set(key, [sample])
        return // not a lane of this graph
      }
      heard.push(sample)
      // A hidden page draws nothing; the tick draws it all when it is shown.
      if (data && !document.hidden) draw()
    },
    setStreamLive: (isLive, since) => {
      if (isLive) {
        if (streamDownAt === null) return
        reconnected = true
        // A read under way was asked before the stream came back, and may not cover what it missed.
        reading = null
        void load()
      } else {
        reconnected = false
        streamDownAt = since === null ? (frame?.readAt ?? now()) : since + skew
        if (data) draw()
      }
    },
    destroy: () => {
      destroyed = true
      clearInterval(ticking)
      clearTimeout(timer)
      clearTimeout(retry)
      cancelAnimationFrame(coast)
      resize.disconnect()
      for (const [target, name, fn, options] of listeners) target.removeEventListener(name, fn, options)
      chart.dispose()
    },
  }
}
