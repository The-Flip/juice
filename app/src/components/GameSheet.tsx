import { Lock } from 'lucide-react'
import { Link } from 'react-router'
import type { Machine } from '@/api/schema'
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
 * (the map's tap does that), and a tap anywhere else closes it.
 */
export function GameSheet({ tile, onClose }: { tile: Tile | null; onClose: () => void }) {
  return (
    <Sheet open={tile !== null} onOpenChange={(open) => open || onClose()} modal={false}>
      {tile && (
        <SheetContent onInteractOutside={(event) => keepsItOpen(event.target) && event.preventDefault()}>
          <GameSheetBody tile={tile} />
        </SheetContent>
      )}
    </Sheet>
  )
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
export function GameSheetBody({ tile }: { tile: Tile }) {
  switch (tile.kind) {
    case 'machine':
      return <MachineContents machine={tile.machine} />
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

/** A juice game: its status, live, and where it is plugged in for someone signed in. */
function MachineContents({ machine: read }: { machine: Machine }) {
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
    </>
  )
}
