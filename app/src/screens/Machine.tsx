import { ChevronLeft } from 'lucide-react'
import { Link, useLocation, useParams } from 'react-router'
import type { Machine as MachineData } from '@/api/schema'
import { useMachine } from '@/api/machines'
import { LoadError } from '@/components/LoadError'
import { MachineActions } from '@/components/MachineActions'
import { MachineStatus } from '@/components/MachineStatus'
import { RecentEvents } from '@/components/RecentEvents'
import { useSession } from '@/api/me'
import { backToMachines } from '@/domain/search'
import { identityText, machineLoadProblem, twoOutletsText, wiringText } from '@/domain/machines'
import { withLive } from '@/domain/stream'
import { useConnection, useLastTickWhileDown, useLiveMachine } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/** A machine's page (`/m/:asset_id`, IA §4 "Machine"): what it is doing now, and since when, and switching it. */
export function Machine() {
  const { assetId = '' } = useParams()
  const machine = useMachine(assetId)
  // Up to Machines as it was left, search and all, when that is where you came from.
  const up = backToMachines(useLocation().state)
  return (
    <main className="mx-auto w-full max-w-2xl px-4 pt-1 pb-6">
      <Link to={up} className="-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground">
        <ChevronLeft aria-hidden className="size-5" />
        Machines
      </Link>
      <Body assetId={assetId} machine={machine} />
    </main>
  )
}

function Body({ assetId, machine }: { assetId: string; machine: ReturnType<typeof useMachine> }) {
  if (machine.data) {
    return (
      <>
        {machine.isError && <LoadError error={machine.error} retrying={machine.isFetching} />}
        <Details machine={machine.data} readAt={machine.dataUpdatedAt} />
      </>
    )
  }
  // As on Machines: a retry after an error goes back to pending; keep the error up.
  if (machine.isError || machine.errorUpdateCount > 0) {
    return <Problem assetId={assetId} machine={machine} />
  }
  return <p className="mt-2 text-muted-foreground">Loading…</p>
}

function Problem({ assetId, machine }: { assetId: string; machine: ReturnType<typeof useMachine> }) {
  const session = useSession()
  const problem = machineLoadProblem(machine.error)
  switch (problem) {
    case 'no_such_machine':
      return (
        <>
          <h1 className="text-2xl font-semibold break-words">No machine {assetId}</h1>
          <p className="mt-2 text-muted-foreground">Nothing in juice has that asset tag. Machines lists every one.</p>
        </>
      )
    case 'two_outlets':
      return (
        <>
          <h1 className="text-2xl font-semibold break-words">{assetId}</h1>
          <p className="mt-2 font-medium">{twoOutletsText(assetId, session.data?.kind === 'signed_in')}</p>
        </>
      )
    case 'failed':
      return <LoadError error={machine.error} retrying={machine.isFetching} />
    default: {
      const unknown: never = problem
      throw new Error(`unknown load problem: ${String(unknown)}`)
    }
  }
}

function Details({ machine: read, readAt }: { machine: MachineData; readAt: number }) {
  const machine = withLive(read, useLiveMachine(read.asset_id))
  // With the stream down, the page says how old what it shows is: the later of
  // the read and the last tick. Not while connecting: the banner covers a
  // stream that never comes up, and the line would flash on every load.
  const down = useConnection() === 'down'
  const lastTick = useLastTickWhileDown()
  const now = useNow()
  const wiring = wiringText(machine)
  return (
    <>
      {/* In full, however long: this is the one place the name is never clipped. */}
      <h1 className="text-2xl font-semibold break-words">{machine.name}</h1>
      <p className="text-muted-foreground">{identityText(machine)}</p>
      {/* Above the status, so the status stays in view as a command changes it. */}
      <div className="mt-4 empty:hidden">
        <MachineActions machine={machine} readAt={readAt} />
      </div>
      <div className="mt-4">
        <MachineStatus machine={machine} now={now} asOf={down ? Math.max(readAt, lastTick ?? 0) : null} />
      </div>
      {wiring && <p className="mt-4 text-muted-foreground">{wiring}</p>}
      <div className="mt-6 empty:hidden">
        <RecentEvents assetId={machine.asset_id} />
      </div>
    </>
  )
}
