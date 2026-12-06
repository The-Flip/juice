import { useCallback, type CSSProperties } from 'react'
import { Link } from 'react-router'
import { useSession } from '@/api/me'
import type { Game } from '@/domain/games'
import { GameActions } from '@/components/GameActions'
import { LockNote } from '@/components/LockNote'
import { StatusChip } from '@/components/StatusChip'
import { Button } from '@/components/ui/button'
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet'
import { gameName, NOT_MONITORED_TEXT, type Tile } from '@/domain/floorMap'
import { gamePath, statusSinceText, whereItIsPluggedIn } from '@/domain/games'
import { plugInPath } from '@/domain/looseEnds'
import { useGameNow } from '@/floor/store'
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
    case 'monitored':
      return <GameSheetGame game={tile.game} readAt={readAt} />
    case 'not_monitored':
      return <NotMonitored tile={tile} />
    default: {
      const unknown: never = tile
      throw new Error(`unknown tile: ${String(unknown)}`)
    }
  }
}

/** A game on the map juice doesn't monitor: on no outlet. Someone who can change outlets can plug it in. */
function NotMonitored({ tile }: { tile: Tile }) {
  const session = useSession().data
  const canPlugIn = session?.kind === 'signed_in' && session.canControlPower
  return (
    <>
      <SheetTitle>{gameName(tile)}</SheetTitle>
      <SheetDescription>{NOT_MONITORED_TEXT}</SheetDescription>
      {canPlugIn && (
        <div className="mt-2 flex justify-end">
          <Button asChild>
            <Link to={plugInPath(tile.place.asset_id)}>Plug in</Link>
          </Button>
        </div>
      )}
    </>
  )
}

/**
 * A juice game: its status, live, where it is plugged in for someone signed
 * in, and the game page's On, Off and Reboot, at the bottom within reach
 * of a thumb. `readAt` is when the games were read. Also a strip's outlet's
 * sheet, for the game on it: the same game, the same buttons.
 */
export function GameSheetGame({ game: read, readAt }: { game: Game; readAt: number }) {
  const game = useGameNow(read)
  const now = useNow()
  const since = statusSinceText(game, now)
  const wiring = whereItIsPluggedIn(game)
  return (
    <>
      <SheetTitle>
        <Link to={gamePath(game.asset_id)} className="underline underline-offset-4">
          {game.name}
        </Link>
      </SheetTitle>
      <SheetDescription asChild>
        <div className="space-y-1">
          <p className="text-2xl font-semibold md:text-3xl">
            <StatusChip status={game.status} large />
          </p>
          {since && <p className="text-lg md:text-xl">{since}</p>}
          <LockNote game={game} now={now} />
          {wiring && (
            <p className="text-muted-foreground">
              <Link to={wiring.path} className="inline-flex min-h-11 items-center underline underline-offset-4">
                {wiring.text}
              </Link>
            </p>
          )}
        </div>
      </SheetDescription>
      {/* Room above the buttons for the line saying what the command is doing. */}
      <div className="mt-6 empty:hidden">
        <GameActions game={game} readAt={readAt} />
      </div>
    </>
  )
}
