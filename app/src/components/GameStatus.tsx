import { Lock } from 'lucide-react'
import type { Game } from '@/domain/games'
import { StatusChip } from '@/components/StatusChip'
import { asOfText } from '@/domain/clock'
import { activityNote, drawText, lockLabel, statusSinceText } from '@/domain/games'

/**
 * A game's status as its own page shows it: the status as the headline,
 * since when, why juice can't say more if it can't, a lock, and the draw now.
 * `asOf` is when a snapshot was read, for a page the stream isn't keeping
 * current; null when it is.
 */
export function GameStatus({ game, now, asOf }: { game: Game; now: number; asOf: number | null }) {
  const since = statusSinceText(game, now)
  const note = activityNote(game)
  const lock = lockLabel(game.lock_mode)
  return (
    <section aria-label="Status" className="space-y-1 rounded-md border p-4">
      <p className="text-3xl font-semibold">
        <StatusChip status={game.status} large />
      </p>
      {since && <p className="text-lg">{since}</p>}
      {note && <p className="text-muted-foreground">{note}</p>}
      {lock && (
        <p className="inline-flex items-center gap-1 font-medium">
          <Lock aria-hidden className="size-4" />
          {lock}
        </p>
      )}
      <dl className="mt-3 flex gap-2 border-t pt-3">
        <dt className="text-muted-foreground">Draw now</dt>
        <dd className="font-medium">{drawText(game.draw_watts)}</dd>
      </dl>
      {asOf !== null && <p className="text-sm text-muted-foreground">{asOfText(asOf)}</p>}
    </section>
  )
}
