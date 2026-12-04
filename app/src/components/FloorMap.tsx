import { useEffect, useMemo, useRef, type ComponentProps, type CSSProperties } from 'react'
import { Lock } from 'lucide-react'
import type { FloorMap as Layout } from '@/api/schema'
import { fitName, gameName, rowSizes, tileNames, tileStatusText, type Tile } from '@/domain/floorMap'
import type { Game } from '@/domain/games'
import { statusColour, statusTextColour } from '@/domain/status'
import { useGameNow } from '@/floor/store'
import { GAP, mapSize } from '@/components/mapSize'
import { CLIP, TILE_TEXT, useTileRoom, type TileRoom } from '@/components/tileRoom'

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
  `${TILE_TEXT} flex size-full items-center justify-center overflow-hidden rounded-sm border px-0.5 text-center outline-offset-1 focus-visible:outline-2 focus-visible:outline-ring`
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

/**
 * A name on a tile in the floor map editor, fitted as the hub's tiles fit
 * theirs: whole, in smaller text on its own tile where it needs it, else
 * shortened in the middle. Hidden from a screen reader, which hears the
 * tile's own label.
 */
export function FittedName({ name, room }: { name: string; room: TileRoom | null }) {
  const fitted = useMemo(() => (room ? fitName(name, room) : null), [name, room])
  const clip = CLIP[(fitted?.size.lines ?? 1) - 1]
  const px = fitted && fitted.size !== room?.[0] ? fitted.size.px : null
  return (
    <span aria-hidden className={`pointer-events-none ${clip}`} style={px === null ? undefined : { fontSize: `${px}px` }}>
      {fitted?.shown ?? name}
    </span>
  )
}
