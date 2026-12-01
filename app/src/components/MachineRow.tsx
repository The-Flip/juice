import { Lock } from 'lucide-react'
import { Link } from 'react-router'
import type { Machine } from '@/api/schema'
import { StatusChip } from '@/components/StatusChip'
import { lockLabel, machinePath } from '@/domain/machines'
import { withLive } from '@/domain/stream'
import { useLiveMachine } from '@/floor/store'

/**
 * One machine in a list, on one line of fixed height so a long list stays
 * dense: the name (clipped if it is long), a lock if it has one, and the
 * status with its colour on the right edge. The whole row leads to the
 * machine's page, where the rest is. Live: a tick changes just this row.
 * `backTo` is the list's own address, for the machine's page to go back up to.
 */
export function MachineRow({ machine: read, backTo }: { machine: Machine; backTo?: string }) {
  const machine = withLive(read, useLiveMachine(read.asset_id))
  const lock = lockLabel(machine.lock_mode)
  return (
    <li>
      <Link
        to={machinePath(machine.asset_id)}
        state={backTo ? { backTo } : undefined}
        className="flex h-11 items-center gap-3 px-4 hover:bg-muted focus-visible:outline-2 focus-visible:-outline-offset-2"
      >
        <span className="min-w-0 flex-1 truncate font-medium">{machine.name}</span>
        {lock && (
          <span className="inline-flex shrink-0 items-center gap-1 text-sm text-muted-foreground">
            <Lock aria-hidden className="size-4" />
            {lock}
          </span>
        )}
        <StatusChip status={machine.status} />
      </Link>
    </li>
  )
}
