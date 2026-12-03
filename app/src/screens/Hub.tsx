import { useCallback, useEffect, useRef } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router'
import { useFloorMap } from '@/api/floorMap'
import type { FloorMap as Layout, Machine } from '@/api/schema'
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
        <TheMap layout={map.data} machines={machines.data} readAt={machines.dataUpdatedAt} sheet={sheet} />
      )}
    </>
  )
}

function TheMap({
  layout,
  machines,
  readAt,
  sheet,
}: {
  layout: Layout
  machines: readonly Machine[]
  readAt: number
  sheet: OpenGame
}) {
  const tiles = floorTiles(layout, machines)
  const open = openTile(tiles, sheet.game)
  // An address naming a game that isn't on the map (gone from it, or never
  // there) opens nothing, and loses the game, so back or a reload can't
  // bring a sheet up out of nowhere later.
  const nameless = sheet.game !== null && open === null
  const { forget } = sheet
  useEffect(() => {
    if (nameless) forget()
  }, [nameless, forget])
  return (
    // While a sheet is up, room under the map so its last rows can scroll clear of it.
    <div className={open ? 'pb-[50dvh]' : undefined}>
      <FloorMap layout={layout} tiles={tiles} open={open?.place.asset_id ?? null} onOpen={sheet.open} />
      <GameSheet tile={open} readAt={readAt} onClose={sheet.close} />
    </div>
  )
}

interface OpenGame {
  game: string | null
  open: (assetId: string) => void
  close: () => void
  forget: () => void
}

/**
 * Which game's sheet is open, kept in the address (`?game=M0018`): the phone's
 * back gesture closes it, and coming back from the machine page finds it open.
 */
function useOpenGame(): OpenGame {
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const { state, key } = useLocation()
  // The history entry a close has already gone back from: a second close
  // before the address changes (two Escapes) must not go back twice.
  const closedFrom = useRef<string | null>(null)
  // Cleared on reaching any entry, so one come back to by going forward can close again.
  useEffect(() => {
    closedFrom.current = null
  }, [key])
  const forget = useCallback(() => navigate({ search: '' }, { replace: true }), [navigate])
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
    close: () => {
      if (closedFrom.current === key) return
      closedFrom.current = key
      if (openedHere(state)) navigate(-1)
      else forget()
    },
    forget,
  }
}
