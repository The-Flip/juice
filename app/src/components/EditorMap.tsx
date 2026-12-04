import { useEffect, useRef, type CSSProperties } from 'react'
import { FittedName } from '@/components/FloorMap'
import { GAP } from '@/components/mapSize'
import { TILE_TEXT, useTileRoom, type TileRoom } from '@/components/tileRoom'
import { cn } from '@/lib/utils'
import { scrollStep, spotName, spotUnderPointer, type Room, type Spot } from '@/domain/floorEdit'

// How long a finger holds still on a game before it lifts. Less, and a swipe
// to scroll picks games up; more, and Chrome offers its long-press menu.
const HOLD_MS = 300
// How far a finger may move before the hold is over and it is a swipe, in px;
// and how far a mouse moves with the button down before it is a drag.
const FINGER_SLOP = 10
const MOUSE_SLOP = 4

/** What one spot shows, decided by the screen. */
export interface SpotView {
  /** The game standing there, if any. */
  game: { assetId: string; tileName: string; spokenName: string; changed: boolean } | null
  /** The game picked to take off the map. */
  selected: boolean
  /** Where the dragged game would land: there, or refused there. */
  target: 'drop' | 'refused' | null
  /** A game the drag would push here. */
  pushed: boolean
  /** The dragged game's own spot, while it is lifted: the game stays there, faded. */
  lifted: boolean
}

/**
 * The room as the editor draws it: every row full height, every spot a target,
 * the columns lettered and the rows numbered. A game is moved by dragging it;
 * a tap on one picks it, and a tap on an empty spot asks what to put there.
 * The drag reports the spot under the pointer as it changes, the page scrolling
 * under it near the top and bottom of `view` (the part of the screen the map
 * scrolls in), and where it was let go: on no spot, or with Escape, it is put
 * back.
 */
export function EditorMap({
  room,
  spots,
  liftedName,
  viewBottom,
  onPick,
  onEmpty,
  onDragOver,
  onDrop,
}: {
  room: Room
  /** What each spot shows, by spot name ("B3"). */
  spots: (spot: Spot) => SpotView
  /** The dragged game's name, for the label under the finger. */
  liftedName: string | null
  /** Where the bars fixed to the bottom of the screen start, in px from its top. */
  viewBottom: () => number
  onPick: (assetId: string) => void
  onEmpty: (spot: Spot) => void
  /** A drag began on a game (`over` its own spot), or moved onto another spot, or off the map (null). */
  onDragOver: (assetId: string, over: Spot | null) => void
  /** Let go: on a spot, or null to put it back. */
  onDrop: (assetId: string, over: Spot | null) => void
}) {
  const grid = useRef<HTMLUListElement>(null)
  const swallowClickRef = useRef(false)
  const drag = useDrag({ grid, room, viewBottom, swallowClickRef, onDragOver, onDrop })
  // Names sized and wrapped as on the hub, measured in the map's own font.
  const textRoom = useTileRoom(grid, room.columns)

  const style = {
    gap: `${GAP}px`,
    gridTemplateColumns: `repeat(${room.columns}, minmax(0, 1fr))`,
    gridTemplateRows: `repeat(${room.rows}, var(--editor-row))`,
  } as CSSProperties
  const cells = []
  for (let row = 1; row <= room.rows; row++) {
    for (let column = 1; column <= room.columns; column++) {
      const spot = { column, row }
      cells.push(
        <li key={spotName(spot)} className="flex min-w-0" style={{ gridColumn: column, gridRow: row }}>
          <SpotButton spot={spot} view={spots(spot)} textRoom={textRoom} onPick={onPick} onEmpty={onEmpty} onPress={drag.press} />
        </li>,
      )
    }
  }

  return (
    <div
      // Rows 44 px tall on every screen: each is a target to hold and to drop on.
      className="grid grid-cols-[1rem_minmax(0,1fr)] gap-x-0.5 pr-0.5 [--editor-row:2.75rem]"
      // Any press in the map is a new gesture: a click held back from the last drag is forgotten.
      onPointerDownCapture={() => (swallowClickRef.current = false)}
      // The click that ends a drag is the drag's, not a tap on the game it ended over.
      onClickCapture={(event) => {
        if (!swallowClickRef.current) return
        swallowClickRef.current = false
        event.preventDefault()
        event.stopPropagation()
      }}
    >
      <div aria-hidden className="col-start-2 grid px-[5px] text-center text-xs text-muted-foreground" style={{ gridTemplateColumns: style.gridTemplateColumns, gap: style.gap }}>
        {Array.from({ length: room.columns }, (_, i) => (
          <span key={i}>{spotName({ column: i + 1, row: 1 }).replace(/\d+$/, '')}</span>
        ))}
      </div>
      <div aria-hidden className="col-start-1 row-start-2 grid py-[5px] text-right text-xs tabular-nums text-muted-foreground" style={{ gridTemplateRows: style.gridTemplateRows, gap: style.gap }}>
        {Array.from({ length: room.rows }, (_, i) => (
          <span key={i} className="self-center">
            {i + 1}
          </span>
        ))}
      </div>
      {/* The room: grey floor inside dark walls, as on the hub. The walls are on
          the box around the grid, so the grid itself starts where its first spot does. */}
      <div className="col-start-2 row-start-2 rounded-sm border-2 border-foreground bg-floor p-[3px]">
        {/* The hub's row height for its text, so names are sized as they are there. */}
        <ul
          ref={grid}
          aria-label="Floor map editor"
          className={`@container grid leading-[1.1] font-medium [--game-row:var(--editor-row)] ${TILE_TEXT}`}
          style={style}
        >
          {cells}
        </ul>
      </div>
      {liftedName !== null && (
        <div
          ref={drag.placeLabel}
          aria-hidden
          className="pointer-events-none fixed z-50 -translate-x-1/2 -translate-y-[130%] rounded-md bg-foreground px-2.5 py-1.5 text-sm font-semibold whitespace-nowrap text-background"
        >
          {liftedName}
        </div>
      )}
    </div>
  )
}

function SpotButton({
  spot,
  view,
  textRoom,
  onPick,
  onEmpty,
  onPress,
}: {
  spot: Spot
  view: SpotView
  textRoom: TileRoom | null
  onPick: (assetId: string) => void
  onEmpty: (spot: Spot) => void
  onPress: (assetId: string, event: React.PointerEvent) => void
}) {
  const where = spotName(spot)
  const target = view.target && (view.target === 'drop' ? 'ring-3 ring-foreground ring-inset' : 'ring-3 ring-destructive ring-inset')
  if (!view.game) {
    return (
      <button
        type="button"
        aria-label={`Empty spot ${where}`}
        onClick={() => onEmpty(spot)}
        className={cn(
          'flex-1 rounded-sm border border-dashed border-transparent bg-foreground/5 hover:border-input focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
          target,
        )}
      />
    )
  }
  const { assetId, tileName, spokenName, changed } = view.game
  return (
    <button
      type="button"
      aria-pressed={view.selected}
      onClick={() => onPick(assetId)}
      onPointerDown={(event) => onPress(assetId, event)}
      onContextMenu={(event) => event.preventDefault()}
      className={cn(
        'relative flex min-w-0 flex-1 touch-manipulation items-center justify-center overflow-hidden rounded-sm border border-input bg-background px-0.5 text-center text-foreground select-none [-webkit-touch-callout:none] focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
        view.selected && 'border-foreground bg-foreground text-background',
        view.lifted && 'opacity-40',
        view.pushed && 'border-2 border-dashed border-foreground',
        target,
      )}
    >
      {/* Touches go to the button, which stays put through a drag, not to the text in it. */}
      <FittedName name={tileName} room={textRoom} />
      {/* What a screen reader hears, as on the hub: the whole name, not the
          shortened one on the tile, and where it stands. Not a label, which
          would have to contain the shortened text a voice user reads off it. */}
      <span className="sr-only">{`${spokenName}, ${where}${changed ? ', changed' : ''}`}</span>
      {/* Changed since the layout saved: a dot in the corner. */}
      {changed && <span aria-hidden className="absolute top-0.5 right-0.5 size-1.5 rounded-full bg-changed" />}
    </button>
  )
}

type Press = {
  assetId: string
  pointerId: number
  startX: number
  startY: number
  finger: boolean
  /** The touch that pressed, once the browser has said which: another finger is not this one. */
  touch?: number
  lifted: boolean
  over: Spot | null
  hold?: ReturnType<typeof setTimeout>
}

/**
 * A press on a game, and the drag it becomes. Kept in refs and window
 * listeners rather than state: the pointer moves many times a second, and
 * only a change of spot is worth drawing again.
 */
function useDrag({
  grid,
  room,
  viewBottom,
  swallowClickRef,
  onDragOver,
  onDrop,
}: {
  grid: React.RefObject<HTMLUListElement | null>
  room: Room
  viewBottom: () => number
  swallowClickRef: React.RefObject<boolean>
  onDragOver: (assetId: string, over: Spot | null) => void
  onDrop: (assetId: string, over: Spot | null) => void
}) {
  const press = useRef<Press | null>(null)
  const at = useRef({ x: 0, y: 0 })
  // The label under the finger, put where the pointer is when it appears and moved with it.
  const label = useRef<HTMLDivElement | null>(null)
  const placeLabel = (element: HTMLDivElement | null) => {
    label.current = element
    if (element) {
      element.style.left = `${at.current.x}px`
      element.style.top = `${at.current.y}px`
    }
  }
  // Lifts a finger's press once it has been held: set by the listeners' effect.
  const holdUp = useRef<() => void>(() => {})
  // The latest of everything the listeners read, so they need not be re-added on each draw.
  const latest = useRef({ room, viewBottom, onDragOver, onDrop })
  useEffect(() => {
    latest.current = { room, viewBottom, onDragOver, onDrop }
  })

  useEffect(() => {
    let frame: number | undefined

    const spotAt = (): Spot | null => {
      const element = grid.current
      if (!element) return null
      return spotUnderPointer(element.getBoundingClientRect(), latest.current.room, GAP, at.current.x, at.current.y)
    }
    const follow = () => {
      const current = press.current
      if (!current?.lifted) return
      if (label.current) {
        label.current.style.left = `${at.current.x}px`
        label.current.style.top = `${at.current.y}px`
      }
      const over = spotAt()
      const same = over && current.over && over.column === current.over.column && over.row === current.over.row
      if (same || (over === null && current.over === null)) return
      current.over = over
      latest.current.onDragOver(current.assetId, over)
    }
    // Near the top or bottom of the view, the page scrolls under the pointer,
    // and what is under it changes though the pointer doesn't move.
    const scroll = () => {
      frame = undefined
      if (!press.current?.lifted) return
      const step = scrollStep({ top: 0, bottom: latest.current.viewBottom() }, at.current.y)
      if (step !== 0) {
        window.scrollBy(0, step)
        follow()
      }
      frame = requestAnimationFrame(scroll)
    }
    const lift = () => {
      const current = press.current
      if (!current || current.lifted) return
      current.lifted = true
      current.over = spotAt()
      latest.current.onDragOver(current.assetId, current.over)
      frame = requestAnimationFrame(scroll)
    }
    const finish = (dropped: boolean) => {
      const current = press.current
      if (!current) return
      clearTimeout(current.hold)
      press.current = null
      if (frame !== undefined) cancelAnimationFrame(frame)
      frame = undefined
      if (!current.lifted) return
      // The click a browser may send after the drag is the drag's, not a tap.
      // Swallowed whenever it comes (after a hold, Chrome sends a finger's
      // late), until the next press in the map or key, a new gesture.
      swallowClickRef.current = true
      latest.current.onDrop(current.assetId, dropped ? current.over : null)
    }

    const onMove = (event: PointerEvent) => {
      const current = press.current
      if (!current || event.pointerId !== current.pointerId) return
      at.current = { x: event.clientX, y: event.clientY }
      const moved = Math.hypot(event.clientX - current.startX, event.clientY - current.startY)
      if (!current.lifted) {
        // A finger that moves before the hold is up is scrolling the page.
        if (current.finger && moved > FINGER_SLOP) finish(false)
        else if (!current.finger && moved > MOUSE_SLOP) lift()
        return
      }
      follow()
    }
    const onUp = (event: PointerEvent) => {
      if (press.current && event.pointerId === press.current.pointerId) finish(true)
    }
    const onCancel = (event: PointerEvent) => {
      const current = press.current
      if (!current || event.pointerId !== current.pointerId) return
      // A finger that has lifted a game is followed by its touch events from
      // here: the browser cancels the pointer as soon as the finger moves,
      // since a tile has to let a swipe scroll the page, and only touchmove
      // can stop that scroll.
      // A pen that sends no touch events (a pen tablet on Windows, say) has
      // nothing else to follow: then the cancel ends it, rather than leaving
      // the game lifted with nothing to let it go.
      if (current.finger && current.lifted && !(event.pointerType === 'pen' && current.touch === undefined)) return
      finish(false)
    }
    const onKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && press.current?.lifted) finish(false)
      // A key that clicks a game is a new gesture too, like a press.
      else if (!press.current) swallowClickRef.current = false
    }
    // The touch that pressed the game: it comes just after the pointer that
    // did, and is the one nearest where that pressed, should two land at once.
    const onTouchStart = (event: TouchEvent) => {
      const current = press.current
      if (!current?.finger || current.touch !== undefined) return
      const away = (touch: Touch) => Math.hypot(touch.clientX - current.startX, touch.clientY - current.startY)
      current.touch = Array.from(event.changedTouches).sort((a, b) => away(a) - away(b))[0]?.identifier
    }
    const pressing = (touches: TouchList) => Array.from(touches).find((touch) => touch.identifier === press.current?.touch)
    // A lifted game is moved by the finger that lifted it, and no other; the page must not scroll with it.
    const onTouchMove = (event: TouchEvent) => {
      if (!press.current?.lifted) return
      event.preventDefault()
      const touch = pressing(event.touches)
      if (!touch) return
      at.current = { x: touch.clientX, y: touch.clientY }
      follow()
    }
    // Let go when that finger lifts: a thumb brushing the screen and lifting again is not a drop.
    // A press whose touch was never told (a touchstart the page missed) ends
    // with any finger, rather than never; until then the game can't follow it.
    const onTouchEnd = (event: TouchEvent) => {
      const current = press.current
      if (!current?.finger || !current.lifted) return
      if (current.touch === undefined || pressing(event.changedTouches)) finish(event.type === 'touchend')
    }
    const holding = () => {
      const current = press.current
      if (current?.finger && !current.lifted) lift()
    }

    window.addEventListener('pointermove', onMove)
    window.addEventListener('pointerup', onUp)
    window.addEventListener('pointercancel', onCancel)
    window.addEventListener('keydown', onKey)
    document.addEventListener('touchstart', onTouchStart)
    document.addEventListener('touchmove', onTouchMove, { passive: false })
    document.addEventListener('touchend', onTouchEnd)
    document.addEventListener('touchcancel', onTouchEnd)
    holdUp.current = holding
    return () => {
      finish(false)
      window.removeEventListener('pointermove', onMove)
      window.removeEventListener('pointerup', onUp)
      window.removeEventListener('pointercancel', onCancel)
      window.removeEventListener('keydown', onKey)
      document.removeEventListener('touchstart', onTouchStart)
      document.removeEventListener('touchmove', onTouchMove)
      document.removeEventListener('touchend', onTouchEnd)
      document.removeEventListener('touchcancel', onTouchEnd)
    }
  }, [grid, swallowClickRef])

  return {
    placeLabel,
    press: (assetId: string, event: React.PointerEvent) => {
      if (event.button !== 0 || press.current) return
      // A finger or a pen holds, then drags, and is followed by its touch
      // events: the browser cancels its pointer to let a tile scroll. A mouse drags at once.
      const finger = event.pointerType !== 'mouse'
      at.current = { x: event.clientX, y: event.clientY }
      press.current = { assetId, pointerId: event.pointerId, startX: event.clientX, startY: event.clientY, finger, lifted: false, over: null }
      if (finger) press.current.hold = setTimeout(() => holdUp.current(), HOLD_MS)
    },
  }
}
