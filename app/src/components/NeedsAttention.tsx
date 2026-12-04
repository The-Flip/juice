import type { ReactNode } from 'react'
import { Link } from 'react-router'
import type { Game } from '@/domain/games'
import { unreachableText } from '@/domain/attention'
import { gamePath } from '@/domain/games'
import { statusColour, statusLabel, type Status } from '@/domain/status'
import { useGamesNeedingAttention, useGameNow, useUnreachable } from '@/floor/store'

/**
 * Needs attention (IA §3 item 2): what juice can't reach, then the games that
 * want someone, abandoned first. Above the map, and only when there is any: no
 * list at all means all is well. Compact, for the people who act on it: a name,
 * a word or two, and the status's colour. One column on a phone, two or three
 * across where there is room for them (beside the map, on a wide screen). A game's row opens its sheet, as its tile does, or
 * its page for a game with no place on the map.
 */
export function NeedsAttention({
  games,
  readAt,
  onTheMap,
  onOpen,
}: {
  games: readonly Game[]
  readAt: number
  onTheMap: (assetId: string) => boolean
  onOpen: (assetId: string) => void
}) {
  const needing = useGamesNeedingAttention(games, readAt)
  const unreachable = useUnreachable()
  if (needing.length === 0 && unreachable.length === 0) return null
  const byAssetId = new Map(games.map((game) => [game.asset_id, game]))
  return (
    <section aria-labelledby="needs-attention" className="@container mb-2 px-2 md:px-0">
      <h2 id="needs-attention" className="sr-only">
        Needs attention
      </h2>
      <ul className="grid gap-1 @lg:grid-cols-2 @4xl:grid-cols-3">
        {/* A dead strip darkens several games at once: the bigger problem, so first. */}
        {unreachable.map((entry) => {
          const { title, detail } = unreachableText(entry)
          return (
            <li key={entry.device_id ?? entry.kind}>
              <div className={ROW}>
                <Row title={title} detail={detail} status="unreachable" />
              </div>
            </li>
          )
        })}
        {needing.map((assetId) => {
          const game = byAssetId.get(assetId)
          if (!game) return null
          return (
            <li key={assetId}>
              <AttentionRow game={game} onTheMap={onTheMap(assetId)} onOpen={onOpen} />
            </li>
          )
        })}
      </ul>
    </section>
  )
}

/** A game that needs someone: live, so it changes (or leaves) with the reading that says so. */
function AttentionRow({
  game: read,
  onTheMap,
  onOpen,
}: {
  game: Game
  onTheMap: boolean
  onOpen: (assetId: string) => void
}) {
  const game = useGameNow(read)
  const row = <Row title={game.name} detail={statusLabel(game.status)} status={game.status} />
  return onTheMap ? (
    <button
      type="button"
      aria-haspopup="dialog"
      // As on a tile: an open sheet stays up for this tap, and switches to this game.
      data-game={game.asset_id}
      className={`${ROW} ${TAPPABLE}`}
      onClick={() => onOpen(game.asset_id)}
    >
      {row}
    </button>
  ) : (
    <Link to={gamePath(game.asset_id)} className={`${ROW} ${TAPPABLE}`}>
      {row}
    </Link>
  )
}

/** The name, what is wrong in a word or two, and the colour last, on the right edge, as a status chip has it. */
function Row({ title, detail, status }: { title: ReactNode; detail: string; status: Status }) {
  return (
    <>
      <span className="min-w-0 flex-1 truncate font-medium">{title}</span>
      <span className="shrink-0 text-muted-foreground">{detail}</span>
      <span
        aria-hidden
        className="size-3.5 shrink-0 rounded-full border border-black/30"
        style={{ backgroundColor: statusColour(status) }}
      />
    </>
  )
}

/** A row a thumb's height at least, grey on white so it stands apart from the map below. */
const ROW = 'flex min-h-11 w-full items-center gap-2 rounded-md bg-muted px-3 text-left md:text-lg'
const TAPPABLE =
  'hover:bg-border focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-ring'
