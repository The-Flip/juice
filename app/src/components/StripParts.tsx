import { useLocation } from 'react-router'
import type { FloorMap as Layout } from '@/api/schema'
import { Button } from '@/components/ui/button'
import { signInHref, type Session } from '@/domain/session'
import { StatusChip } from '@/components/StatusChip'
import { SheetDescription, SheetTitle } from '@/components/ui/sheet'
import { openOutletText, outletDrawText, outletTitle, stripLine, type Outlet, type Strip, outletThenText } from '@/domain/strips'
import { statusColour, statusLabel, statusTextColour } from '@/domain/status'
import { useOutletNow } from '@/floor/store'

/**
 * Where a strip is, small enough for a row of the list: the room, with every
 * game in it a grey dot and this strip's dark. Decoration: the row says its
 * name and what is on it in words.
 */
export function StripThumb({ layout, strip }: { layout: Layout; strip: Strip }) {
  const mine = new Set(stripLine(strip, layout.places))
  const across = layout.columns * 5
  const down = layout.rows * 4
  return (
    <svg aria-hidden viewBox={`0 0 ${across} ${down}`} className="h-[4.5rem] w-[1.875rem] shrink-0">
      <rect width={across} height={down} rx={1.5} className="fill-floor" />
      {layout.places.map((place) => (
        <rect
          key={place.asset_id}
          x={(place.column - 1) * 5 + 0.5}
          y={(place.row - 1) * 4 + 0.5}
          width={4}
          height={3}
          rx={0.6}
          className={mine.has(place.asset_id) ? 'fill-foreground' : 'fill-muted-foreground/35'}
        />
      ))}
    </svg>
  )
}

/**
 * A strip's outlets in order, one square each: a game's in its status's
 * colour, live; an outlet with no game dashed. Decoration too: the row says
 * how many games and how many open.
 */
export function OutletSquares({ strip }: { strip: Strip }) {
  return (
    <span aria-hidden className="grid shrink-0 grid-cols-6 gap-0.5">
      {strip.outlets.map((outlet) => (
        <Square key={outlet.plug_id} outlet={outlet} />
      ))}
    </span>
  )
}

function Square({ outlet }: { outlet: Outlet }) {
  const { status } = useOutletNow(outlet)
  if (!outlet.machine) return <span className="size-4 rounded-[3px] border-[1.5px] border-dashed border-input" />
  return <span className="size-4 rounded-[3px] border border-black/30" style={{ backgroundColor: statusColour(status) }} />
}

/** Why Outlets or a strip's page shows nothing: still asking who this is, or someone not signed in. Outlets are wiring. */
export function StripsNotShown({ session }: { session: Session | undefined }) {
  const here = useLocation()
  switch (session?.kind) {
    case undefined:
    case 'signed_in':
      return null
    case 'visitor':
    case 'ended':
      return (
        <div className="flex flex-col items-start gap-3">
          <p>Sign in to see the outlets.</p>
          <Button asChild>
            <a href={signInHref(here.pathname)}>Sign in</a>
          </Button>
        </div>
      )
    default: {
      const unknown: never = session
      throw new Error(`unknown session: ${JSON.stringify(unknown)}`)
    }
  }
}

/** One outlet in the strip's list: its number in its game's status colour, what is on it, and what it draws. */
/**
 * An outlet in its strip's list. `graph`, on the strip's own page: its colour
 * on the graph, and what it drew as the graph shows it when that isn't now
 * (`then`, at a moment or the view's average; undefined while live).
 */
export function OutletRow({
  outlet,
  onOpen,
  graph,
}: {
  outlet: Outlet
  onOpen: () => void
  graph?: { colour: string; then: { watts: number | null; shown: 'moment' | 'average' } | undefined }
}) {
  const now = useOutletNow(outlet)
  const game = outlet.machine
  const status = statusLabel(now.status)
  return (
    <button
      type="button"
      aria-haspopup="dialog"
      onClick={onOpen}
      className="relative flex min-h-15 w-full items-center gap-3 px-3 py-2 text-left hover:bg-muted focus-visible:bg-muted focus-visible:outline-none"
    >
      {/* Its colour on the graph above: a bar, so it is never taken for the status square. */}
      {graph && <span aria-hidden className="absolute inset-y-1 left-0 w-1.5 rounded-r-sm" style={{ backgroundColor: graph.colour }} />}
      {game ? (
        <span
          aria-hidden
          className="grid size-8 shrink-0 place-items-center rounded-md font-semibold tabular-nums"
          style={{ backgroundColor: statusColour(now.status), color: statusTextColour(now.status) }}
        >
          {outlet.outlet ?? '·'}
        </span>
      ) : (
        <span aria-hidden className="grid size-8 shrink-0 place-items-center rounded-md border-[1.5px] border-dashed border-input text-muted-foreground tabular-nums">
          {outlet.outlet ?? '·'}
        </span>
      )}
      <span className="min-w-0 flex-1">
        {/* A screen reader hears which outlet first; the square shows it. */}
        <span className="sr-only">{outletTitle(outlet)}:</span>{' '}
        <span className={`block truncate ${game ? 'font-medium' : 'text-muted-foreground'}`}>{game ? game.name : 'Open'}</span>
        <span className="block truncate text-sm text-muted-foreground">{game ? status : `${openOutletText(outlet)} · ${status.toLowerCase()}`}</span>
      </span>
      {graph?.then !== undefined ? (
        <span className="flex shrink-0 flex-col items-end text-sm tabular-nums">
          <span>{outletThenText(graph.then.watts, graph.then.shown).watts}</span>
          <span className="text-muted-foreground">{outletThenText(graph.then.watts, graph.then.shown).note}</span>
        </span>
      ) : (
        <span className="shrink-0 text-sm text-muted-foreground tabular-nums">{outletDrawText(now.status, now.draw_watts)}</span>
      )}
    </button>
  )
}

/** An outlet with no game, in its sheet: its status and what it draws, and its Kasa label. */
export function OutletContents({ outlet }: { outlet: Outlet }) {
  const draw = outletDrawText(outlet.status, outlet.draw_watts)
  return (
    <>
      <SheetTitle>{outletTitle(outlet)}</SheetTitle>
      <SheetDescription asChild>
        <div className="space-y-2">
          <p className="text-2xl font-semibold">
            <StatusChip status={outlet.status} large />
          </p>
          {draw && <p className="text-lg tabular-nums">{draw}</p>}
          <p>No game on this outlet.</p>
          <p className="text-muted-foreground">
            Kasa label: <span className="font-mono text-foreground">{outlet.alias.trim() || '(none)'}</span>
          </p>
        </div>
      </SheetDescription>
    </>
  )
}
