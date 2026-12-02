import { cn } from '@/lib/utils'
import { statusColour, statusLabel, type Status } from '@/domain/status'

/**
 * A status as everywhere in juice: its name and, so colour is never the only
 * signal but is the one you scan, its colour last, on the right edge.
 * `large` is a machine's own page, where the status is the headline.
 */
export function StatusChip({ status, large = false }: { status: Status; large?: boolean }) {
  return (
    <span className={cn('inline-flex items-center whitespace-nowrap', large ? 'gap-3' : 'gap-2')}>
      {statusLabel(status)}
      <span
        aria-hidden
        className={cn('shrink-0 rounded-full border border-black/30', large ? 'size-6' : 'size-3.5')}
        style={{ backgroundColor: statusColour(status) }}
      />
    </span>
  )
}
