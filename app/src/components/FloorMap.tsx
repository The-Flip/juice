import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type CSSProperties,
  type RefObject,
} from 'react'
import type { FloorMap as Layout } from '@/api/schema'
import { rowSizes, shortenInMiddle, tileName, wrapsWithin, type Tile } from '@/domain/floorMap'
import type { Machine } from '@/api/schema'
import { statusColour, statusLabel, statusTextColour } from '@/domain/status'
import { withLive } from '@/domain/stream'
import { useLiveMachine } from '@/floor/store'

// Space the header (57 px), the navigation bar (57 px), the hub's own
// padding (16 px) and the room's walls and the floor's edge inside them
// (14 px at most) take, so the map on its own fits one screen. A row with a
// game gets an equal share of what's left after the gaps between rows, within
// limits: no smaller than a finger can still pick out on the smallest phone,
// no larger than reads well on the tablet. A row without one gets half.
const CHROME = '144px'
const ROW_MIN = '30px'
const ROW_MAX = '6rem'
// The tile's padding and border on each side, and the gap between tiles, in
// px. Every tile has the border, transparent on juice's, so all have the same room.
const TILE_PADDING = 2
const TILE_BORDER = 1
const GAP = 2
// A name wraps onto a second line where the row is tall enough (a phone), and
// no further: a third line would be too small to read.
const MOST_LINES = 2

/**
 * The room as a grid, every game in the place it stands: juice's games in
 * their status's colour, live, and the others outlined in neutral. A tile
 * shows the game's name and nothing else; a screen reader hears its status.
 * Tapping one opens it (`onOpen`); the open one is outlined, and scrolled
 * into view above the `clearance` px the sheet covers at the bottom of the
 * screen, once that is known.
 */
export function FloorMap({
  layout,
  tiles,
  open,
  clearance,
  onOpen,
}: {
  layout: Layout
  tiles: readonly Tile[]
  open: string | null
  clearance: number | null
  onOpen: (assetId: string) => void
}) {
  const list = useRef<HTMLUListElement>(null)
  const room = useTileRoom(list, layout.columns)
  const sizes = rowSizes(layout)
  const units = sizes.reduce((sum, size) => sum + (size === 'game' ? 1 : 0.5), 0)
  const style = {
    '--game-row': `clamp(${ROW_MIN}, calc((100dvh - ${CHROME} - ${GAP * (layout.rows - 1)}px) / ${units}), ${ROW_MAX})`,
    gap: `${GAP}px`,
    gridTemplateColumns: `repeat(${layout.columns}, minmax(0, 1fr))`,
    gridTemplateRows: sizes.map((size) => (size === 'game' ? 'var(--game-row)' : 'calc(var(--game-row) / 2)')).join(' '),
  } as CSSProperties

  return (
    // The room: grey floor inside dark walls, so it stands apart from the list above it.
    <ul
      ref={list}
      aria-label="Floor map"
      className="grid rounded-sm border-2 border-foreground bg-floor p-0.5 text-xs leading-[1.1] font-medium md:border-3 md:p-1 md:text-base lg:text-lg"
      style={style}
    >
      {tiles.map((tile) => (
        <li key={tile.place.asset_id} className="flex" style={{ gridColumn: tile.place.column, gridRow: tile.place.row }}>
          <MapTile tile={tile} room={room} open={tile.place.asset_id === open} clearance={clearance} onOpen={onOpen} />
        </li>
      ))}
    </ul>
  )
}

const TILE =
  'flex size-full items-center justify-center overflow-hidden rounded-sm border px-0.5 text-center outline-offset-1 focus-visible:outline-2 focus-visible:outline-ring'
// The open game, picked out while its sheet is up.
const OPEN = 'outline-3 outline-foreground'

interface TileProps {
  tile: Tile
  room: TileRoom | null
  open: boolean
  clearance: number | null
  onOpen: (assetId: string) => void
}

function MapTile({ tile, room, open, clearance, onOpen }: TileProps) {
  const name = tileName(tile.place)
  const shown = useMemo(
    () => (room ? shortenInMiddle(name, (text) => wrapsWithin(text, room.lines, room.fitsOnALine)) : name),
    [name, room],
  )
  const lines = room?.lines ?? 1
  const ref = useRef<HTMLButtonElement>(null)
  // Scrolled clear of the sheet (standing on the bottom bar) once, when it
  // opens and has been measured: not again when it changes height later, or
  // the page would jump back here from wherever the user has scrolled to.
  const measured = clearance !== null
  useEffect(() => {
    // Not in a test's DOM, which has no layout to scroll.
    if (open && measured) ref.current?.scrollIntoView?.({ block: 'nearest' })
  }, [open, measured])
  const button = {
    ref,
    style: open && clearance !== null ? { scrollMarginBottom: `calc(${clearance}px + var(--nav-bar) + 0.5rem)` } : undefined,
    type: 'button' as const,
    'aria-haspopup': 'dialog' as const,
    'aria-expanded': open,
    // The sheet stays open for a tap here, which switches it to this game.
    'data-game': tile.place.asset_id,
    onClick: () => onOpen(tile.place.asset_id),
  }
  switch (tile.kind) {
    case 'machine':
      return (
        <MachineTile
          machine={tile.machine}
          text={{ name, shown, lines }}
          button={button}
          className={`${TILE} border-transparent ${open ? OPEN : ''}`}
        />
      )
    case 'not_monitored':
      return (
        <button {...button} className={`${TILE} border-input bg-background text-muted-foreground ${open ? OPEN : ''}`}>
          <TileText name={name} shown={shown} lines={lines} after=", not monitored by juice" />
        </button>
      )
    default: {
      const unknown: never = tile
      throw new Error(`unknown tile: ${String(unknown)}`)
    }
  }
}

/** A juice game: live, so a tick redraws this tile alone. */
function MachineTile({
  machine: read,
  text,
  button,
  className,
}: {
  machine: Machine
  text: Omit<TileTextProps, 'after'>
  button: ComponentProps<'button'>
  className: string
}) {
  const { status } = withLive(read, useLiveMachine(read.asset_id))
  return (
    <button
      {...button}
      style={{ ...button.style, backgroundColor: statusColour(status), color: statusTextColour(status) }}
      className={className}
    >
      <TileText {...text} after={`, ${statusLabel(status)}`} />
    </button>
  )
}

/**
 * What's on the tile, and what a screen reader hears: the whole name and the
 * status, even when the tile shows the name shortened.
 */
interface TileTextProps {
  name: string
  shown: string
  lines: number
  after: string
}

function TileText({ name, shown, lines, after }: TileTextProps) {
  // Clipped by CSS too, in case the browser wraps a word differently than measured.
  const clip = lines > 1 ? 'line-clamp-2' : 'truncate'
  if (shown === name) {
    return (
      <span className={clip}>
        {name}
        <span className="sr-only">{after}</span>
      </span>
    )
  }
  return (
    <>
      <span aria-hidden className={clip}>
        {shown}
      </span>
      <span className="sr-only">
        {name}
        {after}
      </span>
    </>
  )
}

/** The room a name has on a tile: how many lines, and whether a line of text fits across. */
interface TileRoom {
  lines: number
  fitsOnALine: (text: string) => boolean
}

/**
 * The room on a tile, measured in the map's own font: again whenever the map
 * changes size, and once the web font has loaded, since text measured in the
 * fallback font is narrower. Null where nothing can be measured (a test's
 * DOM): names are then clipped at the end by CSS instead.
 */
function useTileRoom(list: RefObject<HTMLUListElement | null>, columns: number): TileRoom | null {
  const [room, setRoom] = useState<{ width: number; lines: number; font: string } | null>(null)

  useEffect(() => {
    const element = list.current
    if (!element || typeof ResizeObserver === 'undefined') return
    let gone = false
    const measure = () => {
      if (gone) return
      const css = getComputedStyle(element)
      // clientWidth is inside the walls but takes in the floor's edge.
      const inside = element.clientWidth - parseFloat(css.paddingLeft) - parseFloat(css.paddingRight)
      const width = (inside - GAP * (columns - 1)) / columns - 2 * (TILE_PADDING + TILE_BORDER)
      // clientHeight is inside the border already.
      const height = element.querySelector('button')?.clientHeight ?? 0
      // `normal` has no number in it: then one line, rather than none.
      const fit = Math.floor(height / parseFloat(css.lineHeight))
      const lines = Number.isFinite(fit) ? Math.min(MOST_LINES, Math.max(1, fit)) : 1
      setRoom({ width, lines, font: `${css.fontWeight} ${css.fontSize} ${css.fontFamily}` })
    }
    const observer = new ResizeObserver(measure)
    observer.observe(element)
    document.fonts?.ready.then(measure, (error: unknown) => console.warn('juice: web font did not load', error))
    return () => {
      gone = true
      observer.disconnect()
    }
  }, [list, columns])

  return useMemo(() => {
    if (!room) return null
    const context = document.createElement('canvas').getContext('2d')
    if (!context) return null
    context.font = room.font
    return { lines: room.lines, fitsOnALine: (text: string) => context.measureText(text).width <= room.width }
  }, [room])
}
