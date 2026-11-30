import { Lock } from 'lucide-react'
import type { Machine } from '@/api/schema'
import { StatusChip } from '@/components/StatusChip'
import { lockLabel } from '@/domain/machines'

/**
 * One machine in a list, on one line of fixed height so a long list stays
 * dense: the name (clipped if it is long), a lock if it has one, and the
 * status with its colour on the right edge. Why juice can't tell what a
 * machine is doing, and any command in flight, belong on the machine's page.
 */
export function MachineRow({ machine }: { machine: Machine }) {
  const lock = lockLabel(machine.lock_mode)
  return (
    <li className="flex h-11 items-center gap-3 px-4">
      <span className="min-w-0 flex-1 truncate font-medium">{machine.name}</span>
      {lock && (
        <span className="inline-flex shrink-0 items-center gap-1 text-sm text-muted-foreground">
          <Lock aria-hidden className="size-4" />
          {lock}
        </span>
      )}
      <StatusChip status={machine.status} />
    </li>
  )
}
