import { statusColour, statusLabel, type Status } from '@/domain/status'

/**
 * A status as everywhere in juice: its name and, so colour is never the only
 * signal but is the one you scan, its colour last, on the right edge.
 */
export function StatusChip({ status }: { status: Status }) {
  return (
    <span className="inline-flex items-center gap-2 whitespace-nowrap">
      {statusLabel(status)}
      <span
        aria-hidden
        className="size-3.5 shrink-0 rounded-full border border-black/30"
        style={{ backgroundColor: statusColour(status) }}
      />
    </span>
  )
}
