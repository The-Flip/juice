import { useEffect, useMemo, useRef, useState, type CSSProperties, type RefObject } from 'react'
import { Link } from 'react-router'
import type { FloorMap as Layout, Place } from '@/api/schema'
import { rowSizes, tileNames } from '@/domain/floorMap'
import { isPlug, stripLine, stripPath, whereOnStrip, type Strip } from '@/domain/strips'
import { GAP, mapSize } from '@/components/mapSize'
import { FittedName } from '@/components/FloorMap'
import { TILE_TEXT, useTileRoom } from '@/components/tileRoom'

/**
 * The hub's room on Outlets, drawn to say where the strips are (docs/app-v2/
 * outlet_assignment.md, "Strips"): each strip a line through its games in
 * outlet order, and every game a link to its strip. Colour carries status
 * everywhere else, and here the tiles say only which strip, so they are
 * neutral, and a little see-through, so the lines show past them. With
 * `focus`, one strip's games are dark and numbered by outlet and the rest
 * faded. Pointing at a game lights its strip, as pointing at the strip's
 * row in the list does (`lit`): its games edged in black, and its line green.
 */
export function StripsMap({
  layout,
  strips,
  focus = null,
  lit = null,
}: {
  layout: Layout
  strips: readonly Strip[]
  focus?: Strip | null
  lit?: string | null
}) {
  const list = useRef<HTMLUListElement>(null)
  // The strip of the game the pointer is on, if any: before the list's.
  const [pointedAt, setPointedAt] = useState<string | null>(null)
  const lighted = pointedAt ?? lit
  const room = useTileRoom(list, layout.columns)
  const names = useMemo(() => tileNames(layout.places), [layout.places])
  const onStrip = useMemo(() => gamesOnStrips(strips), [strips])
  // On a strip's page, its own line, and the line of the strip pointed at.
  const lines = useMemo(
    () =>
      (focus ? strips.filter((strip) => strip.device_id === focus.device_id || strip.device_id === lighted) : strips)
        .filter((strip) => !isPlug(strip))
        .map((strip) => ({ deviceId: strip.device_id, games: stripLine(strip, layout.places) })),
    [focus, lighted, strips, layout.places],
  )
  // Measured after the lines change, so for a moment it can hold one that
  // should be gone (the pointer has left its strip): draw only those wanted now.
  const measured = useLines(list, lines)
  const drawn = measured.filter((line) => lines.some((wanted) => wanted.deviceId === line.deviceId))
  const sizes = rowSizes(layout)
  const style = {
    ...mapSize(layout),
    gap: `${GAP}px`,
    gridTemplateColumns: `repeat(${layout.columns}, minmax(0, 1fr))`,
    gridTemplateRows: sizes.map((size) => (size === 'game' ? 'var(--game-row)' : 'calc(var(--game-row) / 2)')).join(' '),
  } as CSSProperties

  return (
    <div className="relative mx-auto w-full roomy:max-w-(--map-width)" style={mapSize(layout)}>
      <ul
        ref={list}
        aria-label="Floor map"
        className={`@container grid w-full rounded-sm border-2 border-foreground bg-floor p-0.5 leading-[1.1] font-medium md:border-3 md:p-1 ${TILE_TEXT}`}
        style={style}
      >
        {layout.places.map((place) => (
          <li key={place.asset_id} className="relative z-[2] flex" style={{ gridColumn: place.column, gridRow: place.row }}>
            <StripTile
              place={place}
              name={names.get(place.asset_id) ?? place.name ?? place.asset_id}
              room={room}
              on={onStrip.get(place.asset_id) ?? null}
              focus={focus}
              lit={lighted}
              onPoint={setPointedAt}
            />
          </li>
        ))}
      </ul>
      {/* Under the tiles, over the floor: a line shows between them, not across their names. */}
      <svg aria-hidden className="pointer-events-none absolute inset-0 z-[1] size-full overflow-visible">
        {/* The lit one last, so it is drawn over any it crosses. */}
        {[...drawn.filter((line) => line.deviceId !== lighted), ...drawn.filter((line) => line.deviceId === lighted)].map((line) => (
          <polyline
            key={line.deviceId}
            points={line.points}
            fill="none"
            strokeLinecap="round"
            strokeLinejoin="round"
            className={line.deviceId === lighted ? 'stroke-wire' : focus ? 'stroke-foreground' : 'stroke-muted-foreground/70'}
            strokeWidth={line.deviceId === lighted || focus ? 3 : 2}
          />
        ))}
      </svg>
    </div>
  )
}

interface OnStrip {
  strip: Strip
  /** Its outlet on the strip, 1 to 6; null on a plug. */
  outlet: number | null
}

function gamesOnStrips(strips: readonly Strip[]): Map<string, OnStrip> {
  const on = new Map<string, OnStrip>()
  for (const strip of strips) {
    for (const outlet of strip.outlets) {
      if (outlet.machine && !on.has(outlet.machine.asset_id)) on.set(outlet.machine.asset_id, { strip, outlet: outlet.outlet })
    }
  }
  return on
}

const TILE = 'flex size-full items-center justify-center overflow-hidden rounded-sm border px-0.5 text-center'

function StripTile({
  place,
  name,
  room,
  on,
  focus,
  lit,
  onPoint,
}: {
  place: Place
  name: string
  room: ReturnType<typeof useTileRoom>
  on: OnStrip | null
  focus: Strip | null
  lit: string | null
  onPoint: (deviceId: string | null) => void
}) {
  const spoken = place.name ?? place.asset_id
  if (!on) {
    // On no strip: a game juice has no outlet for. On the map, for finding your way.
    return (
      <span data-tile className={`${TILE} border-dashed border-input bg-background/40 text-muted-foreground ${focus ? 'opacity-50' : ''}`}>
        <FittedName name={name} room={room} />
        <span className="sr-only">{spoken}, on no strip</span>
      </span>
    )
  }
  const mine = focus?.device_id === on.strip.device_id
  const lighted = lit === on.strip.device_id
  const where = whereOnStrip(on.strip, on.outlet)
  // Lit, a heavy black edge on its own see-through face: a dark face would hide the green line.
  const look = mine
    ? 'border-foreground bg-foreground/85 text-background'
    : lighted
      ? 'border-foreground bg-background/75 ring-3 ring-inset ring-foreground'
      : `border-input bg-background/75 ${focus ? 'opacity-50' : ''}`
  return (
    <Link
      to={stripPath(on.strip.device_id)}
      data-tile
      data-game={place.asset_id}
      data-lit={lighted || undefined}
      onPointerEnter={() => onPoint(on.strip.device_id)}
      onPointerLeave={() => onPoint(null)}
      className={`${TILE} relative outline-offset-1 focus-visible:outline-2 focus-visible:outline-ring ${look}`}
    >
      {(mine || (focus && lighted)) && on.outlet !== null && (
        <span aria-hidden className="absolute top-0 left-0.5 text-[0.625rem] leading-tight font-bold">
          {on.outlet}
        </span>
      )}
      <FittedName name={name} room={room} />
      <span className="sr-only">
        {spoken}, {where}
      </span>
    </Link>
  )
}

interface DrawnLine {
  deviceId: string
  points: string
}

/**
 * Each line's points, through the middle of its games' tiles, in px from the
 * map's corner: measured, since a row's height is the screen's, and again
 * whenever the map changes size. None where nothing can be measured (a test's DOM).
 */
function useLines(list: RefObject<HTMLUListElement | null>, lines: readonly { deviceId: string; games: readonly string[] }[]): DrawnLine[] {
  const [drawn, setDrawn] = useState<DrawnLine[]>([])
  useEffect(() => {
    const element = list.current
    if (!element || typeof ResizeObserver === 'undefined') return
    const measure = () => {
      const corner = element.getBoundingClientRect()
      const centre = (assetId: string) => {
        const tile = element.querySelector(`[data-game="${CSS.escape(assetId)}"]`)
        if (!tile) return null
        const box = tile.getBoundingClientRect()
        return `${(box.left - corner.left + box.width / 2).toFixed(1)},${(box.top - corner.top + box.height / 2).toFixed(1)}`
      }
      setDrawn(
        lines.flatMap(({ deviceId, games }) => {
          const points = games.map(centre).filter((point) => point !== null)
          return points.length > 1 ? [{ deviceId, points: points.join(' ') }] : []
        }),
      )
    }
    const observer = new ResizeObserver(measure)
    observer.observe(element)
    return () => observer.disconnect()
  }, [list, lines])
  return drawn
}
