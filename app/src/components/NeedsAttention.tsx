import type { ReactNode } from 'react'
import { Link } from 'react-router'
import type { Machine } from '@/api/schema'
import { unreachableText } from '@/domain/attention'
import { machinePath } from '@/domain/machines'
import { statusColour, statusLabel, type Status } from '@/domain/status'
import { withLive } from '@/domain/stream'
import { useGamesNeedingAttention, useLiveMachine, useUnreachable } from '@/floor/store'

/**
 * Needs attention (IA §3 item 2): what juice can't reach, then the games that
 * want someone, abandoned first. Above the map, and only when there is any: no
 * list at all means all is well. Compact, for the people who act on it: a name,
 * a word or two, and the status's colour. One column on a phone, two or three
 * across where there is room for them (beside the map, on a wide screen). A game's row opens its sheet, as its tile does, or
 * its page for a game with no place on the map.
 */
export function NeedsAttention({
  machines,
  readAt,
  onTheMap,
  onOpen,
}: {
  machines: readonly Machine[]
  readAt: number
  onTheMap: (assetId: string) => boolean
  onOpen: (assetId: string) => void
}) {
  const games = useGamesNeedingAttention(machines, readAt)
  const unreachable = useUnreachable()
  if (games.length === 0 && unreachable.length === 0) return null
  const byAssetId = new Map(machines.map((machine) => [machine.asset_id, machine]))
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
        {games.map((assetId) => {
          const machine = byAssetId.get(assetId)
          if (!machine) return null
          return (
            <li key={assetId}>
              <GameRow machine={machine} onTheMap={onTheMap(assetId)} onOpen={onOpen} />
            </li>
          )
        })}
      </ul>
    </section>
  )
}

/** A game that needs someone: live, so it changes (or leaves) with the reading that says so. */
function GameRow({
  machine: read,
  onTheMap,
  onOpen,
}: {
  machine: Machine
  onTheMap: boolean
  onOpen: (assetId: string) => void
}) {
  const machine = withLive(read, useLiveMachine(read.asset_id))
  const row = <Row title={machine.name} detail={statusLabel(machine.status)} status={machine.status} />
  return onTheMap ? (
    <button
      type="button"
      aria-haspopup="dialog"
      // As on a tile: an open sheet stays up for this tap, and switches to this game.
      data-game={machine.asset_id}
      className={`${ROW} ${TAPPABLE}`}
      onClick={() => onOpen(machine.asset_id)}
    >
      {row}
    </button>
  ) : (
    <Link to={machinePath(machine.asset_id)} className={`${ROW} ${TAPPABLE}`}>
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
