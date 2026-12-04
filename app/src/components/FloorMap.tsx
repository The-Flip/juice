import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type CSSProperties,
  type RefObject,
} from 'react'
import { Lock } from 'lucide-react'
import type { FloorMap as Layout } from '@/api/schema'
import { fitName, gameName, rowSizes, textSizes, tileNames, tileStatusText, type TextSize, type Tile } from '@/domain/floorMap'
import type { Game } from '@/domain/games'
import { statusColour, statusTextColour } from '@/domain/status'
import { useGameNow } from '@/floor/store'
import { GAP, mapSize } from '@/components/mapSize'

// The tile's padding and border on each side, and the gap between tiles, in
// px. Every tile has the border, transparent on juice's, so all have the same room.
const TILE_PADDING = 2
const TILE_BORDER = 1
// What CSS clips a tile's text to on one, two or three lines, should the
// browser wrap a word differently than measured. A name wraps onto as many
// lines as its row has room for, up to as many as there are here.
const CLIP = ['truncate', 'line-clamp-2', 'line-clamp-3'] as const
const MOST_LINES = CLIP.length
// A name too long for its tile at the map's own size may take smaller text
// down to this: whole in 10 px reads better than "Cent…ede" in 12. Below it
// a name is shortened in the middle instead.
const SMALLEST_TEXT = 10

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
  const names = useMemo(() => tileNames(layout.places), [layout.places])
  const sizes = rowSizes(layout)
  const style = {
    ...mapSize(layout),
    gap: `${GAP}px`,
    gridTemplateColumns: `repeat(${layout.columns}, minmax(0, 1fr))`,
    gridTemplateRows: sizes.map((size) => (size === 'game' ? 'var(--game-row)' : 'calc(var(--game-row) / 2)')).join(' '),
  } as CSSProperties

  return (
    // The room: grey floor inside dark walls, so it stands apart from the list above it.
    <ul
      ref={list}
      aria-label="Floor map"
      className="@container mx-auto grid w-full rounded-sm border-2 border-foreground bg-floor p-0.5 leading-[1.1] font-medium md:border-3 md:p-1 roomy:max-w-(--map-width)"
      style={style}
    >
      {tiles.map((tile) => (
        <li key={tile.place.asset_id} className="flex" style={{ gridColumn: tile.place.column, gridRow: tile.place.row }}>
          <MapTile
            tile={tile}
            name={names.get(tile.place.asset_id) ?? gameName(tile)}
            room={room}
            open={tile.place.asset_id === open}
            clearance={clearance}
            onOpen={onOpen}
          />
        </li>
      ))}
    </ul>
  )
}

// A tile's text follows the tile, not the screen: as large as the map's width
// allows, but no larger than lets a name wrap onto two lines in its row (a
// whole name in two lines reads better from across a room than a bigger one
// cut short). A phone's size at the least, the tablet's largest at the most.
// That is the map's own size; a name that doesn't fit it takes smaller text
// on its own tile (SMALLEST_TEXT).
const TILE =
  'text-[clamp(0.75rem,min(3cqw,calc((var(--game-row)-6px)/2.2)),1.125rem)] flex size-full items-center justify-center overflow-hidden rounded-sm border px-0.5 text-center outline-offset-1 focus-visible:outline-2 focus-visible:outline-ring'
// The open game, picked out while its sheet is up.
const OPEN = 'outline-3 outline-foreground'

interface TileProps {
  tile: Tile
  /** What the tile says (`tileNames`). */
  name: string
  room: TileRoom | null
  open: boolean
  clearance: number | null
  onOpen: (assetId: string) => void
}

function MapTile({ tile, name, room, open, clearance, onOpen }: TileProps) {
  // A screen reader hears the game's whole name, as its sheet says it.
  const spoken = gameName(tile)
  const fitted = useMemo(() => (room ? fitName(name, room) : null), [name, room])
  const shown = fitted?.shown ?? name
  const lines = fitted?.size.lines ?? 1
  // Smaller than the map's own size only on the tile that needs it, and on its
  // name, not the tile: the map's own size is measured from a tile.
  const px = fitted && fitted.size !== room?.[0] ? fitted.size.px : null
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
    case 'monitored':
      return (
        <MonitoredTile
          game={tile.game}
          text={{ spoken, shown, lines, px }}
          button={button}
          className={`${TILE} border-transparent ${open ? OPEN : ''}`}
        />
      )
    case 'not_monitored':
      return (
        <button {...button} className={`${TILE} border-input bg-background text-muted-foreground ${open ? OPEN : ''}`}>
          <TileText spoken={spoken} shown={shown} lines={lines} px={px} after=", not monitored by juice" />
        </button>
      )
    default: {
      const unknown: never = tile
      throw new Error(`unknown tile: ${String(unknown)}`)
    }
  }
}

/** A juice game: live, so a tick redraws this tile alone. */
function MonitoredTile({
  game: read,
  text,
  button,
  className,
}: {
  game: Game
  text: Omit<TileTextProps, 'after'>
  button: ComponentProps<'button'>
  className: string
}) {
  const game = useGameNow(read)
  const { status } = game
  return (
    <button
      {...button}
      style={{ ...button.style, backgroundColor: statusColour(status), color: statusTextColour(status) }}
      className={`relative ${className}`}
    >
      <TileText {...text} after={tileStatusText(game)} />
      {/* Its colour is still its status; the message waits in its sheet. */}
      {game.lock_mode && <Lock aria-hidden className="absolute top-0.5 right-0.5 size-3" />}
    </button>
  )
}

/**
 * What's on the tile, and what a screen reader hears: the game's whole name
 * and its status, however the tile shows the name.
 */
interface TileTextProps {
  spoken: string
  shown: string
  lines: number
  /** Smaller text than the map's own, in px, or null for the map's own. */
  px: number | null
  after: string
}

function TileText({ spoken, shown, lines, px, after }: TileTextProps) {
  // Clipped by CSS too, in case the browser wraps a word differently than measured.
  const clip = CLIP[lines - 1]
  const size = px === null ? undefined : { fontSize: `${px}px` }
  if (shown === spoken) {
    return (
      <span className={clip} style={size}>
        {spoken}
        <span className="sr-only">{after}</span>
      </span>
    )
  }
  return (
    <>
      <span aria-hidden className={clip} style={size}>
        {shown}
      </span>
      <span className="sr-only">
        {spoken}
        {after}
      </span>
    </>
  )
}

/** A size a tile's text may be, in px: the map's own first, then smaller ones, down to SMALLEST_TEXT. */
interface TileTextSize extends TextSize {
  px: number
}
type TileRoom = readonly [TileTextSize, ...TileTextSize[]]

/**
 * The sizes a tile's text may be, and the room each leaves, measured in the
 * map's own font: again whenever the map changes size, and once the web font
 * has loaded, since text measured in the fallback font is narrower. Null where
 * nothing can be measured (a test's DOM): names are then clipped at the end
 * by CSS instead.
 */
function useTileRoom(list: RefObject<HTMLUListElement | null>, columns: number): TileRoom | null {
  // A tile's room in px, and the map's own text: its size, line height as a share of it, and font.
  const [room, setRoom] = useState<{ width: number; height: number; size: number; leading: number; weight: string; family: string } | null>(null)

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
      // The tile sets its own font, from the map's width.
      const tile = element.querySelector('button')
      const text = tile ? getComputedStyle(tile) : css
      // clientHeight is inside the border already.
      const height = tile?.clientHeight ?? 0
      const size = parseFloat(text.fontSize)
      setRoom({ width, height, size, leading: parseFloat(text.lineHeight) / size, weight: text.fontWeight, family: text.fontFamily })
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
    // Measured at each size, not scaled from one: the browser rounds a glyph's
    // width differently at each, enough to wrap or clip a name at its edge.
    const sizeAt = (px: number): TileTextSize | null => {
      const context = document.createElement('canvas').getContext('2d')
      if (!context) return null
      context.font = `${room.weight} ${px}px ${room.family}`
      // `normal` has no number in it: then one line, rather than none.
      const fit = Math.floor(room.height / (px * room.leading))
      const lines = Number.isFinite(fit) ? Math.min(MOST_LINES, Math.max(1, fit)) : 1
      return { px, lines, fitsOnALine: (text: string) => context.measureText(text).width <= room.width }
    }
    const [own, ...smaller] = textSizes(room.size, SMALLEST_TEXT).map(sizeAt)
    if (!own) return null
    return [own, ...smaller.filter((size) => size !== null)] as const
  }, [room])
}
