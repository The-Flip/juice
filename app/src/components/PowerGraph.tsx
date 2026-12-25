import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useId, useMemo, useRef, useState } from 'react'
import { MOST_GRAPH_EVENTS, gameEventsPath, readGameEvents, readGamePower, readStripPower } from '@/api/power'
import { requestProblem } from '@/api/client'
import { EVENTS_KEY } from '@/api/events'
import { useSession } from '@/api/me'
import { recentEntries } from '@/domain/events'
import { DAY, FIRST, type GraphEvent, type Lane, SPANS, dayOf, midnight } from '@/domain/power'
import type { ValuesShown } from '@/domain/stripPower'
import { useConnection, useFloor, useLastTickWhileDown } from '@/floor/store'
import { useNow } from '@/lib/useNow'
import { cn } from '@/lib/utils'
import { type Graph, type GraphState, createGraph } from './powerChart'

/**
 * A game's power over time (docs/app-v2/power_graphs.md): live, a second a
 * pixel to begin with, and everything but the drawing beneath it. Visitors
 * get the graph and the status bar; the events name people, so not those.
 */
export default function PowerGraph({ assetId, name }: { assetId: string; name: string }) {
  const client = useQueryClient()
  const games = useMemo(() => new Map([[assetId, assetId]]), [assetId])
  const [day, setDay] = useState<string | null>(null)
  const { events, failed, partial } = useGraphEvents(assetId, day)
  return (
    <GraphView
      label={`${name}’s power over time`}
      source={assetId}
      stacked={false}
      read={(start, end, step) => readGamePower(client, assetId, start, end, step)}
      games={games}
      events={events}
      onState={(state) => setDay(state.showsEvents ? state.day : null)}
    >
      {failed && <p className="mt-1 text-destructive">Couldn’t read what was done to this game, so none of it is marked.</p>}
      {partial && <p className="mt-1 text-muted-foreground">Only the newest {MOST_GRAPH_EVENTS} things done to this game are marked.</p>}
    </GraphView>
  )
}

/** What a strip's graph shows for each outlet, by plug, for its outlet list; null while live. */
export type StripMoment = { values: ReadonlyMap<number, number | null>; shown: ValuesShown } | null

/**
 * A strip's outlets over time, stacked, with their total on top: no status
 * bar and no events. `outlets` maps each outlet's plug to the game on it, if
 * any; `onMoment` tells the page's outlet list what to show for each.
 */
export function StripPowerGraph({
  deviceId,
  name,
  outlets,
  onMoment,
}: {
  deviceId: string
  name: string
  outlets: ReadonlyMap<number, string | null>
  onMoment: (moment: StripMoment) => void
}) {
  const client = useQueryClient()
  const sent = useRef<StripMoment>(null)
  const games = useMemo(() => {
    const byLane = new Map<string, string>()
    for (const [plugId, assetId] of outlets) if (assetId) byLane.set(String(plugId), assetId)
    return byLane
  }, [outlets])
  return (
    <GraphView
      label={`${name}’s power over time`}
      source={deviceId}
      stacked
      read={(start, end, step) => readStripPower(client, deviceId, start, end, step)}
      games={games}
      events={NO_EVENTS}
      onState={(state) => {
        const next = state.live ? null : { values: new Map([...state.values].map(([key, w]) => [Number(key), w])), shown: state.valuesShown }
        // Every tick and mouse move tells it again: the page hears only a change.
        if (sameMoment(next, sent.current)) return
        sent.current = next
        onMoment(next)
      }}
    />
  )
}

const NO_EVENTS: readonly GraphEvent[] = []

function sameMoment(a: StripMoment, b: StripMoment): boolean {
  if (a === null || b === null) return a === b
  return a.shown === b.shown && a.values.size === b.values.size && [...a.values].every(([plug, w]) => b.values.get(plug) === w)
}

/**
 * The graph and the row beneath it. `source` names what is graphed: the graph
 * starts again when it changes. `games` maps a lane to the game whose stream
 * readings it hears.
 */
function GraphView({
  label,
  source,
  stacked,
  read,
  games,
  events,
  onState,
  children,
}: {
  label: string
  source: string
  stacked: boolean
  read: (start: number, end: number, step: number) => Promise<Lane[]>
  games: ReadonlyMap<string, string>
  events: readonly GraphEvent[]
  onState?: (state: GraphState) => void
  children?: React.ReactNode
}) {
  const chartRef = useRef<HTMLDivElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const graphRef = useRef<Graph | null>(null)
  const [state, setState] = useState<GraphState | null>(null)
  const [open, setOpen] = useState(false)
  const panelId = useId()
  const now = useNow()
  // Read through refs, so a new function or map from a render doesn't start the graph again.
  const latest = useRef({ read, games, onState })
  useEffect(() => {
    const before = latest.current.games
    latest.current = { read, games, onState }
    // A lane that now shows another game starts from that game's reading: the stream sends it only when it changes.
    for (const [key, assetId] of games) {
      const live = before.get(key) === assetId ? undefined : useFloor.getState().live[assetId]
      if (live) graphRef.current?.hear(key, { watts: live.draw_watts, status: stacked ? null : live.status })
    }
  })

  useEffect(() => {
    if (!chartRef.current || !overlayRef.current) return
    const graph = createGraph({
      chart: chartRef.current,
      overlay: overlayRef.current,
      read: (start, end, step) => latest.current.read(start, end, step),
      stacked,
      now: () => Date.now(),
      current: (key) => {
        const assetId = latest.current.games.get(key)
        const live = assetId === undefined ? undefined : useFloor.getState().live[assetId]
        return live ? { watts: live.draw_watts, status: stacked ? null : live.status } : null
      },
      onState: (next) => {
        setState(next)
        latest.current.onState?.(next)
      },
    })
    graphRef.current = graph
    return () => {
      graph.destroy()
      graphRef.current = null
    }
  }, [source, stacked])

  // The stream's readings, as they come: it sends a game's only when they change.
  useEffect(
    () =>
      useFloor.subscribe((floor, before) => {
        for (const [key, assetId] of latest.current.games) {
          const now = floor.live[assetId]
          if (now && now !== before.live[assetId]) graphRef.current?.hear(key, { watts: now.draw_watts, status: stacked ? null : now.status })
        }
      }),
    [stacked],
  )
  // 'connecting' is how every page starts: only a stream that dropped is down.
  const streaming = useConnection() !== 'down'
  const lastTick = useLastTickWhileDown()
  // Again once the drawing has loaded (`ready`): it may come after both.
  const ready = state !== null
  // `source`: a new graph starts knowing nothing of the stream, so it is told again.
  useEffect(() => graphRef.current?.setStreamLive(streaming, lastTick), [streaming, lastTick, ready, source])
  useEffect(() => graphRef.current?.setEvents(events), [events, ready, source])

  const readout = state?.readout
  const live = state?.live ?? true
  return (
    <section aria-label="Power" className="select-none">
      <div className="relative h-56">
        {/* The keyboard's and a screen reader's way into the graph: a real slider through time. */}
        <input
          type="range"
          disabled={!ready}
          aria-label={label}
          min={FIRST}
          max={Math.max(now, state?.end ?? now)}
          value={state?.end ?? now}
          aria-valuetext={readout ? `${readout.when}, ${readout.watts}` : 'Reading…'}
          onKeyDown={(e) => {
            if (graphRef.current?.key(e.key)) e.preventDefault()
          }}
          onChange={(e) => graphRef.current?.endAt(Number(e.target.value))}
          className="peer sr-only"
        />
        <div
          ref={chartRef}
          aria-hidden
          className="h-full w-full touch-pan-y rounded-md peer-focus-visible:ring-2 peer-focus-visible:ring-ring"
        />
        <canvas ref={overlayRef} aria-hidden className="pointer-events-none absolute inset-0 h-full w-full" />
      </div>
      {state?.problem && <p className="mt-1 text-destructive">{state.problem}</p>}
      {children}
      <div className="mt-1 flex items-center justify-between gap-2">
        <p className="flex min-w-0 flex-col leading-tight">
          <span className="font-semibold tabular-nums">{readout?.when ?? 'Reading…'}</span>
          <span className="text-sm text-muted-foreground">{readout?.whenNote ?? '\u00a0'}</span>
        </p>
        <button
          type="button"
          disabled={!ready}
          aria-label="More controls"
          aria-expanded={open}
          aria-controls={panelId}
          onClick={() => setOpen(!open)}
          className="min-h-11 min-w-11 rounded-md px-2 text-lg font-semibold tracking-widest hover:bg-accent"
        >
          •••
        </button>
        <button
          type="button"
          disabled={!ready}
          aria-pressed={live}
          onClick={() => graphRef.current?.goLive()}
          className="inline-flex min-h-11 items-center gap-2 rounded-md px-2 font-medium hover:bg-accent"
        >
          <span aria-hidden className={cn('size-2.5 rounded-full', live ? 'bg-[var(--status-playing)]' : 'border border-muted-foreground')} />
          Live
        </button>
        <p className="flex min-w-0 flex-col items-end leading-tight">
          <span className="font-semibold tabular-nums">{readout?.watts ?? '–'}</span>
          <span className="text-sm text-muted-foreground">{readout?.wattsNote ?? '\u00a0'}</span>
        </p>
      </div>
      <div id={panelId} hidden={!open} className="mt-2 space-y-2">
        <fieldset className="flex flex-wrap gap-1">
          <legend className="sr-only">How much to show</legend>
          {['near', ...SPANS.map(([n]) => n)].map((span) => (
            <button
              key={span}
              type="button"
              disabled={!ready}
              aria-pressed={state?.span === span}
              onClick={() => graphRef.current?.showSpan(span)}
              className="min-h-11 rounded-md border px-3 aria-pressed:bg-primary aria-pressed:text-primary-foreground"
            >
              {span === 'near' ? (state?.near ?? 'Close') : span}
            </button>
          ))}
        </fieldset>
        <div className="flex items-center gap-2">
          <button type="button" disabled={!ready} onClick={() => graphRef.current?.earlier()} className="min-h-11 rounded-md border px-3">
            Earlier
          </button>
          <input
            type="date"
            disabled={!ready}
            aria-label="Go to a day"
            value={state?.day ?? ''}
            min={dayOf(FIRST)}
            max={dayOf(Math.max(now, state?.end ?? now))}
            onChange={(e) => e.target.value && graphRef.current?.goToDay(e.target.value)}
            className="min-h-11 min-w-0 flex-1 rounded-md border px-2"
          />
          <button
            type="button"
            disabled={!ready || live}
            onClick={() => graphRef.current?.later()}
            className="min-h-11 rounded-md border px-3 disabled:opacity-40"
          >
            Later
          </button>
        </div>
      </div>
    </section>
  )
}

/**
 * The events around `day` (YYYY-MM-DD), said as the game's page says them, for
 * someone signed in; none for a visitor, and none while the graph is too wide
 * to show them (`day` null). Read again with the page's own list.
 */
function useGraphEvents(assetId: string, day: string | null): { events: readonly GraphEvent[]; failed: boolean; partial: boolean } {
  const session = useSession()
  const me = session.data?.kind === 'signed_in' ? session.data.actor : null
  const signedIn = session.data?.kind === 'signed_in'
  const around = day === null ? null : midnight(day)
  const path = around === null ? null : gameEventsPath(assetId, around - 2 * DAY, around + 2 * DAY)
  const events = useQuery({
    queryKey: [...EVENTS_KEY, assetId, 'graph', around],
    queryFn: ({ signal }) => readGameEvents(path ?? '', signal),
    enabled: signedIn && path !== null,
  })
  // A disabled query keeps what it read: once the session ends, its names are not shown.
  const marks = useMemo(
    () =>
      signedIn && events.data
        ? recentEntries(events.data.events, me, events.data.events.length).map((e) => ({ at: e.at, text: e.short ?? e.text }))
        : [],
    [events.data, me, signedIn],
  )
  // A session that ended asks who is looking again, so the shell says so at once.
  const client = useQueryClient()
  const sessionEnded = requestProblem(events.error).kind === 'session_ended'
  useEffect(() => {
    if (sessionEnded) void client.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, client])
  // Said only to someone signed in: an ended session is the shell's to say, and a visitor reads no events.
  return {
    events: marks,
    failed: signedIn && events.isError && !sessionEnded,
    // More than could be read: the oldest aren't marked, and that is said.
    partial: signedIn && events.data !== undefined && events.data.next_before !== null,
  }
}
