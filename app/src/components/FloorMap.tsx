import { useEffect, useMemo, useRef, useState, type CSSProperties, type RefObject } from 'react'
import type { FloorMap as Layout } from '@/api/schema'
import { floorTiles, rowSizes, shortenInMiddle, tileName, wrapsWithin, type Tile } from '@/domain/floorMap'
import type { Machine } from '@/api/schema'
import { statusColour, statusLabel, statusTextColour } from '@/domain/status'
import { withLive } from '@/domain/stream'
import { useLiveMachine } from '@/floor/store'

// Space the header (57 px), the navigation bar (57 px) and the hub's own
// padding (16 px) take, so the map on its own fits one screen. A row with a
// game gets an equal share of what's left after the gaps between rows, within
// limits: no smaller than a finger can still pick out on the smallest phone,
// no larger than reads well on the tablet. A row without one gets half.
const CHROME = '130px'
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
 */
export function FloorMap({ layout, machines }: { layout: Layout; machines: readonly Machine[] }) {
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
    <ul ref={list} aria-label="Floor map" className="grid text-xs leading-[1.1] font-medium md:text-base lg:text-lg" style={style}>
      {floorTiles(layout, machines).map((tile) => (
        <MapTile key={tile.place.asset_id} tile={tile} room={room} />
      ))}
    </ul>
  )
}

const TILE = 'flex items-center justify-center overflow-hidden rounded-sm border px-0.5 text-center'

function MapTile({ tile, room }: { tile: Tile; room: TileRoom | null }) {
  const name = tileName(tile.place)
  const shown = useMemo(
    () => (room ? shortenInMiddle(name, (text) => wrapsWithin(text, room.lines, room.fitsOnALine)) : name),
    [name, room],
  )
  const lines = room?.lines ?? 1
  const place = { gridColumn: tile.place.column, gridRow: tile.place.row }
  switch (tile.kind) {
    case 'machine':
      return <MachineTile machine={tile.machine} name={name} shown={shown} lines={lines} place={place} />
    case 'not_monitored':
      return (
        <li style={place} className={`${TILE} border-input bg-background text-muted-foreground`}>
          <TileText name={name} shown={shown} lines={lines} after=", not monitored by juice" />
        </li>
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
  name,
  shown,
  lines,
  place,
}: {
  machine: Machine
  name: string
  shown: string
  lines: number
  place: CSSProperties
}) {
  const { status } = withLive(read, useLiveMachine(read.asset_id))
  return (
    <li
      style={{ ...place, backgroundColor: statusColour(status), color: statusTextColour(status) }}
      className={`${TILE} border-transparent`}
    >
      <TileText name={name} shown={shown} lines={lines} after={`, ${statusLabel(status)}`} />
    </li>
  )
}

/**
 * What's on the tile, and what a screen reader hears: the whole name and the
 * status, even when the tile shows the name shortened.
 */
function TileText({ name, shown, lines, after }: { name: string; shown: string; lines: number; after: string }) {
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
      const width = (element.clientWidth - GAP * (columns - 1)) / columns - 2 * (TILE_PADDING + TILE_BORDER)
      // clientHeight is inside the border already.
      const height = element.querySelector('li')?.clientHeight ?? 0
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
