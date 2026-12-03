import { useLocation, useNavigate, useSearchParams } from 'react-router'
import { useFloorMap } from '@/api/floorMap'
import { useMachines } from '@/api/machines'
import { FloorMap } from '@/components/FloorMap'
import { GameSheet } from '@/components/GameSheet'
import { LoadError } from '@/components/LoadError'
import { floorTiles, openTile, openedHere, OPENED_HERE } from '@/domain/floorMap'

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
  const sheet = useOpenGame()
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
        <TheMap layout={map.data} machines={machines.data} sheet={sheet} />
      )}
    </>
  )
}

function TheMap({
  layout,
  machines,
  sheet,
}: {
  layout: Parameters<typeof floorTiles>[0]
  machines: Parameters<typeof floorTiles>[1]
  sheet: ReturnType<typeof useOpenGame>
}) {
  const tiles = floorTiles(layout, machines)
  const open = openTile(tiles, sheet.game)
  return (
    <>
      <FloorMap layout={layout} tiles={tiles} open={open?.place.asset_id ?? null} onOpen={sheet.open} />
      <GameSheet tile={open} onClose={sheet.close} />
    </>
  )
}

/**
 * Which game's sheet is open, kept in the address (`?game=M0018`): the phone's
 * back gesture closes it, and coming back from the machine page finds it open.
 */
function useOpenGame() {
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const { state } = useLocation()
  return {
    game: params.get('game'),
    // Another game while one is open takes its place: back still goes to the hub.
    open: (assetId: string) =>
      navigate(
        { search: `?${new URLSearchParams({ game: assetId })}` },
        params.has('game') ? { replace: true, state } : { state: OPENED_HERE },
      ),
    // Opened here: back a step, as the back gesture would. Opened by a link or a
    // reload of one: the game out of the address, staying on the hub.
    close: () => (openedHere(state) ? navigate(-1) : navigate({ search: '' }, { replace: true })),
  }
}
