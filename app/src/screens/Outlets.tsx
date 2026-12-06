import { useState } from 'react'
import { Link } from 'react-router'
import { useFloorMap } from '@/api/floorMap'
import { useSession } from '@/api/me'
import { useStrips } from '@/api/strips'
import type { FloorMap as Layout } from '@/api/schema'
import { LoadError } from '@/components/LoadError'
import { LooseEnds } from '@/components/LooseEnds'
import { OutletSquares, StripsNotShown, StripThumb } from '@/components/StripParts'
import { StripsMap } from '@/components/StripsMap'
import { looseEnds } from '@/domain/looseEnds'
import { isPlug, stripCounts, stripName, stripPath, stripPlace, stripsInFloorOrder, stripSummary, type Strip } from '@/domain/strips'
import { useNow } from '@/lib/useNow'

/**
 * Outlets (`/outlets`), for anyone signed in (docs/app-v2/outlet_assignment.md,
 * "Strips"): where the map and the outlets disagree, if anywhere; the floor
 * map with each strip drawn through its games, then every strip from the top
 * of the map down, then the plugs with one outlet.
 */
export function Outlets() {
  const session = useSession()
  const signedIn = session.data?.kind === 'signed_in'
  const canChange = session.data?.kind === 'signed_in' && session.data.canControlPower
  return (
    // No side margins on a phone, as on the hub: the map takes the full width.
    <main className="mx-auto w-full max-w-2xl py-3 md:px-4">
      <h1 className="mb-3 px-4 text-xl font-semibold md:px-0">Outlets</h1>
      {signedIn ? (
        <TheStrips canChange={canChange} />
      ) : (
        <div className="px-4 md:px-0">
          <StripsNotShown session={session.data} />
        </div>
      )}
    </main>
  )
}

function TheStrips({ canChange }: { canChange: boolean }) {
  const strips = useStrips()
  const map = useFloorMap()
  // The strip pointed at in the list, darkened on the map.
  const [lit, setLit] = useState<string | null>(null)
  if (!strips.data) {
    if (strips.isError) return <LoadError error={strips.error} retrying={strips.isFetching} />
    return <p className="px-4 text-muted-foreground md:px-0">Loading the strips…</p>
  }
  if (strips.data.strips.length === 0) {
    return <p className="px-4 text-muted-foreground md:px-0">juice knows no strips yet. They appear once tap reports them.</p>
  }
  const places = map.data?.places ?? []
  const ordered = stripsInFloorOrder(strips.data.strips, places)
  const rows = ordered.filter((strip) => !isPlug(strip))
  const plugs = ordered.filter(isPlug)
  return (
    <div className="space-y-4">
      {strips.isError && <LoadError error={strips.error} retrying={strips.isFetching} />}
      {map.isError && <LoadError error={map.error} retrying={map.isFetching} />}
      <p className="px-4 text-muted-foreground md:px-0">{stripCounts(rows, plugs)}</p>
      {map.data && <LooseEnds ends={looseEnds(map.data, strips.data.strips)} canChange={canChange} />}
      {map.data && map.data.places.length > 0 && (
        <div>
          <StripsMap layout={map.data} strips={strips.data.strips} lit={lit} />
          <p className="mt-2 px-4 text-sm text-muted-foreground md:px-0">Each line joins one strip’s games, outlet 1 first. Tap a game to open its strip.</p>
        </div>
      )}
      <StripList label="Strips" strips={rows} layout={map.data ?? null} onLit={setLit} />
      {plugs.length > 0 && (
        <>
          <h2 className="px-4 pt-2 text-sm font-semibold tracking-wide text-muted-foreground uppercase md:px-0">Plugs of their own</h2>
          <StripList label="Plugs of their own" strips={plugs} layout={map.data ?? null} onLit={setLit} />
        </>
      )}
    </div>
  )
}

function StripList({
  label,
  strips,
  layout,
  onLit,
}: {
  label: string
  strips: readonly Strip[]
  layout: Layout | null
  onLit: (deviceId: string | null) => void
}) {
  const now = useNow()
  return (
    <ul aria-label={label} className="divide-y border-y md:rounded-md md:border">
      {strips.map((strip) => {
        const placed = layout !== null && stripPlace(strip, layout.places) !== null
        return (
          <li key={strip.device_id}>
            <Link
              to={stripPath(strip.device_id)}
              // A strip juice can't reach is greyed, as its games are.
              className={`flex min-h-16 items-center gap-3 px-4 py-2 hover:bg-muted focus-visible:bg-muted ${strip.status === 'unreachable' ? 'bg-muted/60' : ''}`}
              onPointerEnter={() => onLit(strip.device_id)}
              onPointerLeave={() => onLit(null)}
              onFocus={() => onLit(strip.device_id)}
              onBlur={() => onLit(null)}
            >
              {layout && <StripThumb layout={layout} strip={strip} />}
              <span className="min-w-0 flex-1">
                <span className="block truncate font-semibold">{stripName(strip)}</span>
                <span className="block text-sm text-muted-foreground">{stripSummary(strip, now)}</span>
                {layout && !placed && <span className="block text-sm text-muted-foreground">No game on the map</span>}
              </span>
              <OutletSquares strip={strip} />
            </Link>
          </li>
        )
      })}
    </ul>
  )
}
