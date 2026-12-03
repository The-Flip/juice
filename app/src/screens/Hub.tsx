import { useCallback, useEffect, useRef, useState, type RefObject } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router'
import { useFloorMap } from '@/api/floorMap'
import type { FloorMap as Layout, Machine } from '@/api/schema'
import { useMachines } from '@/api/machines'
import { CountsAndKey } from '@/components/CountsAndKey'
import { FloorMap } from '@/components/FloorMap'
import { mapSize } from '@/components/mapSize'
import { GameSheet, type Column } from '@/components/GameSheet'
import { LoadError } from '@/components/LoadError'
import { NeedsAttention } from '@/components/NeedsAttention'
import { floorTiles, openTile, openedHere, OPENED_HERE, type Tile } from '@/domain/floorMap'

/** The hub (`/`), IA §3: needs attention, then the floor map with its counts and key. */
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
  if (!machines.data) return error ?? <p className="px-4 text-muted-foreground">Loading the floor…</p>
  const tiles = map.data ? floorTiles(map.data, machines.data) : []
  // A read that failed after one that worked (a reconnect's re-read): what was
  // read stays, as it last was, with the error above it. The tablet is left
  // alone all day.
  return (
    <>
      {error}
      {/* On a phone or a screen held upright, one column: what needs attention
          above the map, pushing it down rather than shrinking it (the page
          scrolls), and the counts and key below. On a wide screen held
          sideways, those beside the map, so everything fits on one screen:
          the map as wide as its limit allows, the column beside it what is
          left (20rem at least, 36rem at most), the two centred together. */}
      <div
        className="wide:mx-auto wide:grid wide:max-w-[calc(var(--map-width)+1.5rem+36rem)] wide:grid-cols-[minmax(0,var(--map-width))_minmax(20rem,1fr)] wide:grid-rows-[auto_1fr] wide:items-start wide:gap-x-6"
        // The map's size, for laying out its column. FloorMap sets the same on
        // itself, from the same layout, so it can stand alone (/_states).
        style={map.data ? mapSize(map.data) : undefined}
      >
        {/* Not waiting on the map: what needs someone matters more. */}
        <div className="wide:col-start-2 wide:row-start-1">
          <NeedsAttention
            machines={machines.data}
            readAt={machines.dataUpdatedAt}
            onTheMap={(assetId) => openTile(tiles, assetId) !== null}
            onOpen={sheet.open}
          />
        </div>
        {!map.data ? (
          !error && <p className="px-4 text-muted-foreground wide:col-start-1 wide:row-start-1">Loading the floor…</p>
        ) : map.data.places.length === 0 ? (
          <p className="px-4 text-muted-foreground wide:col-start-1 wide:row-start-1">No floor layout yet.</p>
        ) : (
          <TheMap layout={map.data} tiles={tiles} machines={machines.data} readAt={machines.dataUpdatedAt} sheet={sheet} />
        )}
      </div>
    </>
  )
}

function TheMap({
  layout,
  tiles,
  machines,
  readAt,
  sheet,
}: {
  layout: Layout
  tiles: readonly Tile[]
  machines: readonly Machine[]
  readAt: number
  sheet: OpenGame
}) {
  const open = openTile(tiles, sheet.game)
  // An address naming a game that isn't on the map (gone from it, or never
  // there) opens nothing, and loses the game, so back or a reload can't
  // bring a sheet up out of nowhere later.
  const nameless = sheet.game !== null && open === null
  const { forget } = sheet
  useEffect(() => {
    if (nameless) forget()
  }, [nameless, forget])
  // How much of the screen the sheet covers, above the bottom bar: null with none up.
  const [covered, setCovered] = useState<number | null>(null)
  const clearance = open ? covered : null
  // Room at the end of the page while a sheet is up, for the last row to
  // scroll clear of it, and no more: the sheet's own height. Kept once it
  // closes until scrolled out of view, so closing never moves the page.
  const [room, setRoom] = useState(0)
  const onHeight = useCallback((px: number | null) => {
    setCovered(px)
    if (px !== null) setRoom(px)
  }, [])
  const spacer = useRef<HTMLDivElement>(null)
  const cell = useRef<HTMLDivElement>(null)
  const column = useColumn(cell)
  const held = !open && room > 0
  useEffect(() => {
    if (!held) return
    const release = () => {
      // Out of view, or the page not scrolled at all (the tablet, all day):
      // then taking it away moves nothing.
      const top = spacer.current?.getBoundingClientRect().top
      if (top === undefined || top >= window.innerHeight || window.scrollY === 0) setRoom(0)
    }
    release()
    window.addEventListener('scroll', release, { passive: true })
    return () => window.removeEventListener('scroll', release)
  }, [held])
  return (
    <>
      <div ref={cell} className="wide:col-start-1 wide:row-span-2 wide:row-start-1">
        <FloorMap layout={layout} tiles={tiles} open={open?.place.asset_id ?? null} clearance={clearance} onOpen={sheet.open} />
      </div>
      <div className="wide:col-start-2 wide:row-start-2">
        <CountsAndKey machines={machines} readAt={readAt} />
      </div>
      <div ref={spacer} aria-hidden className="wide:col-span-full" style={{ height: room }} />
      {/* Under the map's own column, so a finger goes straight down from a tile to its buttons. */}
      <GameSheet tile={open} readAt={readAt} onClose={sheet.close} onHeight={onHeight} column={column} />
    </>
  )
}

/**
 * Where the map's column is across the screen, in px: again whenever it or the
 * window changes size. Null where nothing can be measured (a test's DOM).
 */
function useColumn(element: RefObject<HTMLElement | null>): Column | null {
  const [column, setColumn] = useState<Column | null>(null)
  useEffect(() => {
    const target = element.current
    if (!target || typeof ResizeObserver === 'undefined') return
    const measure = () => {
      const { left, width } = target.getBoundingClientRect()
      setColumn((was) => (was?.left === left && was.width === width ? was : { left, width }))
    }
    const observer = new ResizeObserver(measure)
    observer.observe(target)
    // The page too: a scrollbar coming or going moves a centred column
    // without changing its size or the window's.
    observer.observe(document.documentElement)
    window.addEventListener('resize', measure)
    return () => {
      observer.disconnect()
      window.removeEventListener('resize', measure)
    }
  }, [element])
  return column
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
  // Back from a sheet, the browser would put the page back where it was when
  // the sheet opened. It is left where it is instead: the hub's entry says so
  // while a sheet opened from it is up (see `open`). Every entry reached is
  // set back at once, the sheet's own included (a new entry copies the one
  // before), so other pages' back still finds its place.
  const sheetUp = params.has('game')
  useEffect(() => {
    window.history.scrollRestoration = 'auto'
  }, [key])
  const forget = useCallback(() => navigate({ search: '' }, { replace: true }), [navigate])
  return {
    game: params.get('game'),
    // Another game while one is open takes its place: back still goes to the hub.
    open: (assetId: string) => {
      if (!sheetUp) window.history.scrollRestoration = 'manual'
      navigate(
        { search: `?${new URLSearchParams({ game: assetId })}` },
        sheetUp ? { replace: true, state } : { state: OPENED_HERE },
      )
    },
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
