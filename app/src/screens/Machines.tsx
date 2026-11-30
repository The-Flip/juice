import { useMachines } from '@/api/machines'
import { LoadError } from '@/components/LoadError'
import { MachineRow } from '@/components/MachineRow'
import { machineCount } from '@/domain/machines'

/** The Machines spoke (`/machines`, IA §4): every machine, A–Z, with its status. */
export function Machines() {
  const machines = useMachines()
  return (
    <main className="mx-auto w-full max-w-2xl py-6">
      <h1 className="px-4 text-2xl font-semibold">Machines</h1>
      <Listing machines={machines} />
    </main>
  )
}

function Listing({ machines }: { machines: ReturnType<typeof useMachines> }) {
  // The list, when there is one; a refetch that fails keeps showing it under the error.
  if (machines.data) {
    if (machines.data.length === 0) {
      return (
        <>
          {machines.isError && <Failed machines={machines} />}
          <p className="mt-4 px-4 text-muted-foreground">No machines are assigned yet.</p>
        </>
      )
    }
    return (
      <>
        {machines.isError && <Failed machines={machines} />}
        <p className="mt-1 px-4 text-muted-foreground">{machineCount(machines.data.length)}</p>
        <ul aria-label="Machines" className="mt-4 divide-y border-y sm:rounded-md sm:border-x">
          {machines.data.map((machine) => (
            <MachineRow key={machine.asset_id} machine={machine} />
          ))}
        </ul>
      </>
    )
  }
  // As in the shell: a retry after an error puts the query back to pending, and
  // the error must stay on screen (saying it is retrying) rather than blink to
  // "Loading" and back.
  if (machines.isError || machines.errorUpdateCount > 0) return <Failed machines={machines} />
  return <p className="mt-4 px-4 text-muted-foreground">Loading machines…</p>
}

function Failed({ machines }: { machines: ReturnType<typeof useMachines> }) {
  return (
    <div className="mt-4">
      <LoadError error={machines.error} retrying={machines.isFetching} />
    </div>
  )
}
