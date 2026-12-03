import { Lock } from 'lucide-react'
import { useCallback, type CSSProperties } from 'react'
import { Link } from 'react-router'
import type { Machine } from '@/api/schema'
import { MachineActions } from '@/components/MachineActions'
import { StatusChip } from '@/components/StatusChip'
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet'
import { gameName, NOT_MONITORED_TEXT, type Tile } from '@/domain/floorMap'
import { lockLabel, machinePath, statusSinceText, wiringText } from '@/domain/machines'
import { withLive } from '@/domain/stream'
import { useLiveMachine } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/**
 * A game tapped on the floor map, in a half-screen sheet over it
 * (docs/app-v2/floor_map.md, "Tapping a game"). None open when `tile` is null.
 * It leaves the map usable: tapping another game switches the sheet to it
 * (the map's tap does that), and a tap anywhere else closes it. `onHeight`
 * is told how tall it stands, in px, as that changes, and null once it is gone.
 */
export function GameSheet({
  tile,
  readAt,
  onClose,
  onHeight,
  column = null,
}: {
  tile: Tile | null
  readAt: number
  onClose: () => void
  onHeight: (px: number | null) => void
  column?: Column | null
}) {
  const measured = useCallback(
    (element: HTMLElement | null) => {
      if (!element || typeof ResizeObserver === 'undefined') return
      const observer = new ResizeObserver(() => onHeight(element.offsetHeight))
      observer.observe(element)
      return () => {
        observer.disconnect()
        onHeight(null)
      }
    },
    [onHeight],
  )
  return (
    <Sheet open={tile !== null} onOpenChange={(open) => open || onClose()} modal={false}>
      {tile && (
        <SheetContent ref={measured} style={under(column)} onInteractOutside={(event) => keepsItOpen(event.target) && event.preventDefault()}>
          {/* Keyed: a message or a question about one game never carries over to the next. */}
          <GameSheetBody key={tile.place.asset_id} tile={tile} readAt={readAt} />
        </SheetContent>
      )}
    </Sheet>
  )
}

/** Where a column of the page is across the screen, in px. */
export interface Column {
  left: number
  width: number
}

/**
 * Centred under `column` and no wider than it, rather than in the middle of
 * the screen: on a wide screen the map is in a column of its own. Unknown,
 * the middle of the screen, as the sheet's own classes have it.
 */
function under(column: Column | null): CSSProperties | undefined {
  if (!column) return undefined
  const width = `min(28rem, ${column.width}px)`
  return { left: column.left + column.width / 2, right: 'auto', width, marginLeft: `calc(${width} / -2)` }
}

/**
 * A tap (or the focus) outside the sheet that doesn't close it: on a game,
 * which switches the sheet to that game, or on a link, which goes where it
 * leads. Closing first would race the link's own navigation, and lose it.
 */
function keepsItOpen(target: EventTarget | null): boolean {
  return target instanceof Element && target.closest('[data-game], a[href]') !== null
}

/** What the sheet says about a game: its own, so the states gallery can show it without the sheet. */
export function GameSheetBody({ tile, readAt }: { tile: Tile; readAt: number }) {
  switch (tile.kind) {
    case 'machine':
      return <MachineContents machine={tile.machine} readAt={readAt} />
    case 'not_monitored':
      return (
        <>
          <SheetTitle>{gameName(tile)}</SheetTitle>
          <SheetDescription>{NOT_MONITORED_TEXT}</SheetDescription>
        </>
      )
    default: {
      const unknown: never = tile
      throw new Error(`unknown tile: ${String(unknown)}`)
    }
  }
}

/**
 * A juice game: its status, live, where it is plugged in for someone signed
 * in, and the machine page's On, Off and Reboot, at the bottom within reach
 * of a thumb. `readAt` is when the machines were read.
 */
function MachineContents({ machine: read, readAt }: { machine: Machine; readAt: number }) {
  const machine = withLive(read, useLiveMachine(read.asset_id))
  const since = statusSinceText(machine, useNow())
  const lock = lockLabel(machine.lock_mode)
  const wiring = wiringText(machine)
  return (
    <>
      <SheetTitle>
        <Link to={machinePath(machine.asset_id)} className="underline underline-offset-4">
          {machine.name}
        </Link>
      </SheetTitle>
      <SheetDescription asChild>
        <div className="space-y-1">
          <p className="text-2xl font-semibold md:text-3xl">
            <StatusChip status={machine.status} large />
          </p>
          {since && <p className="text-lg md:text-xl">{since}</p>}
          {lock && (
            <p className="inline-flex items-center gap-1 font-medium">
              <Lock aria-hidden className="size-4" />
              {lock}
            </p>
          )}
          {wiring && <p className="text-muted-foreground">{wiring}</p>}
        </div>
      </SheetDescription>
      {/* Room above the buttons for the line saying what the command is doing. */}
      <div className="mt-6 empty:hidden">
        <MachineActions machine={machine} readAt={readAt} />
      </div>
    </>
  )
}
