import { useFloorMap } from '@/api/floorMap'
import { useMachines } from '@/api/machines'
import { FloorMap } from '@/components/FloorMap'
import { LoadError } from '@/components/LoadError'

/** The hub (`/`), IA §3. Needs attention, open and close, and the counts arrive in later steps. */
export function Hub() {
  return (
    <main className="py-2 md:px-4">
      {/* Not shown: the header already says "juice", but a screen reader still needs the page's heading. */}
      <h1 className="sr-only">Home</h1>
      <TheFloorNow />
    </main>
  )
}

/**
 * The floor map (docs/app-v2/floor_map.md). It needs both reads: the map says
 * where games stand, the machines which of them are juice's and their status.
 */
function TheFloorNow() {
  const map = useFloorMap()
  const machines = useMachines()
  const failed = map.isError ? map : machines.isError ? machines : null
  const error = failed && <LoadError error={failed.error} retrying={failed.isFetching} />
  if (!map.data || !machines.data) return error ?? <p className="px-4 text-muted-foreground">Loading the floor…</p>
  // A read that failed after one that worked (a reconnect's re-read): the map
  // stays, as it last was, with the error above it. The tablet is left alone all day.
  return (
    <>
      {error}
      {map.data.places.length === 0 ? (
        <p className="px-4 text-muted-foreground">No floor layout yet.</p>
      ) : (
        <FloorMap layout={map.data} machines={machines.data} />
      )}
    </>
  )
}
