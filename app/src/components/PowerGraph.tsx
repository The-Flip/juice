import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useId, useMemo, useRef, useState } from 'react'
import { MOST_GRAPH_EVENTS, gameEventsPath, readGameEvents, readGamePower } from '@/api/power'
import { requestProblem } from '@/api/client'
import { EVENTS_KEY } from '@/api/events'
import { useSession } from '@/api/me'
import { recentEntries } from '@/domain/events'
import { DAY, FIRST, type GraphEvent, SPANS, dayOf, midnight } from '@/domain/power'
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
  const chartRef = useRef<HTMLDivElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const graphRef = useRef<Graph | null>(null)
  const [state, setState] = useState<GraphState | null>(null)
  const [open, setOpen] = useState(false)
  const client = useQueryClient()
  const panelId = useId()
  const now = useNow()

  useEffect(() => {
    if (!chartRef.current || !overlayRef.current) return
    const graph = createGraph({
      chart: chartRef.current,
      overlay: overlayRef.current,
      read: (start, end, step) => readGamePower(client, assetId, start, end, step),
      now: () => Date.now(),
      current: () => {
        const live = useFloor.getState().live[assetId]
        return live ? { watts: live.draw_watts, status: live.status } : null
      },
      onState: setState,
    })
    graphRef.current = graph
    return () => {
      graph.destroy()
      graphRef.current = null
    }
  }, [assetId, client])

  // The stream's readings, as they come: it sends a game's only when they change.
  useEffect(
    () =>
      useFloor.subscribe((floor, before) => {
        const now = floor.live[assetId]
        if (now && now !== before.live[assetId]) graphRef.current?.hear({ watts: now.draw_watts, status: now.status })
      }),
    [assetId],
  )
  // 'connecting' is how every page starts: only a stream that dropped is down.
  const streaming = useConnection() !== 'down'
  const lastTick = useLastTickWhileDown()
  // Again once the drawing has loaded (`ready`): it may come after both.
  const ready = state !== null
  // `assetId`: a new game's graph starts knowing nothing of the stream, so it is told again.
  useEffect(() => graphRef.current?.setStreamLive(streaming, lastTick), [streaming, lastTick, ready, assetId])

  const { events, failed: eventsFailed, partial: eventsPartial } = useGraphEvents(assetId, state?.showsEvents ? state.day : null)
  useEffect(() => graphRef.current?.setEvents(events), [events, ready, assetId])

  const readout = state?.readout
  const live = state?.live ?? true
  return (
    <section aria-label="Power" className="select-none">
      <div className="relative h-56">
        {/* The keyboard's and a screen reader's way into the graph: a real slider through time. */}
        <input
          type="range"
          disabled={!ready}
          aria-label={`${name}’s power over time`}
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
      {eventsFailed && <p className="mt-1 text-destructive">Couldn’t read what was done to this game, so none of it is marked.</p>}
      {eventsPartial && <p className="mt-1 text-muted-foreground">Only the newest {MOST_GRAPH_EVENTS} things done to this game are marked.</p>}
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
  const marks = useMemo(
    // A disabled query keeps what it read: once the session ends, its names are not shown.
    () =>
      signedIn && events.data
        ? recentEntries(events.data.events, me, events.data.events.length).map((e) => ({ at: e.at, text: e.text }))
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
