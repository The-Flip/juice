import { Lock } from 'lucide-react'
import type { Machine } from '@/api/schema'
import { StatusChip } from '@/components/StatusChip'
import { asOfText } from '@/domain/clock'
import { activityNote, drawText, lockLabel, statusSinceText } from '@/domain/machines'

/**
 * A machine's status as its own page shows it: the status as the headline,
 * since when, why juice can't say more if it can't, a lock, and the draw now.
 * `asOf` is when a snapshot was read, for a page the stream isn't keeping
 * current; null when it is.
 */
export function MachineStatus({ machine, now, asOf }: { machine: Machine; now: number; asOf: number | null }) {
  const since = statusSinceText(machine, now)
  const note = activityNote(machine)
  const lock = lockLabel(machine.lock_mode)
  return (
    <section aria-label="Status" className="space-y-1 rounded-md border p-4">
      <p className="text-3xl font-semibold">
        <StatusChip status={machine.status} large />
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
        <dd className="font-medium">{drawText(machine.draw_watts)}</dd>
      </dl>
      {asOf !== null && <p className="text-sm text-muted-foreground">{asOfText(asOf)}</p>}
    </section>
  )
}
