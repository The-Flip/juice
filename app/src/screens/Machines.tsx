import { useEffect, useRef, useState } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router'
import type { Machine } from '@/api/schema'
import { useMachines } from '@/api/machines'
import { LoadError } from '@/components/LoadError'
import { SearchField, SearchResults } from '@/components/MachineSearch'
import { OpenAndClose } from '@/components/OpenAndClose'
import { useLiveStatuses } from '@/floor/store'
import { machinePath, machineSortFrom, machinesSorted, type MachineSort } from '@/domain/machines'
import { machinesListPath, machinesMatching, theOnlyMatch } from '@/domain/search'

// How long typing pauses before the address catches up. Not every key: Safari
// refuses a page more than 100 address changes in 10 s, which holding
// Backspace on a tablet could reach.
const ADDRESS_DELAY_MS = 300

/** Marks an address this screen wrote, to tell it from one someone went to. */
const TYPED = { typed: true }

/** Whether this screen wrote the address. Not by identity: the browser stores a copy. */
function wasTyped(state: unknown): boolean {
  return typeof state === 'object' && state !== null && 'typed' in state
}

/**
 * The Machines spoke (`/machines`, IA §4): every machine with its status, A–Z
 * or sorted by status or year, and a search to find one.
 */
export function Machines() {
  const machines = useMachines()
  const [params] = useSearchParams()
  const location = useLocation()
  const navigate = useNavigate()
  // Typed into here, and copied to the address so Back from a machine
  // returns to the same search. Not read back from it while typing: the
  // address catching up would move the cursor.
  const [query, setQuery] = useState(() => params.get('q') ?? '')
  const field = useRef<HTMLInputElement>(null)
  const pending = useRef<ReturnType<typeof setTimeout>>(undefined)

  // Somewhere else sent this screen to a new address (Machines in the bar,
  // with a search showing): it shows that address's search, not the old one.
  const [address, setAddress] = useState(location.key)
  if (address !== location.key) {
    setAddress(location.key)
    if (!wasTyped(location.state)) setQuery(params.get('q') ?? '')
  }
  // …and what was typed before it doesn't follow it into the address.
  useEffect(() => {
    if (!wasTyped(location.state)) clearTimeout(pending.current)
  }, [location])

  // On a phone the keyboard would cover half the list before anyone asked for
  // it; on a tablet or laptop, the field is ready to type into.
  useEffect(() => {
    if (wideScreen()) field.current?.focus()
    return () => clearTimeout(pending.current)
  }, [])

  // In the address, so Back from a machine comes back to it.
  const sort = machineSortFrom(params.get('sort'))
  // By status, the order follows the stream: the same status the rows show.
  const live = useLiveStatuses(sort === 'status')
  const matching = machines.data
    ? machinesSorted(machinesMatching(machines.data, query), sort, (machine) => live[machine.asset_id] ?? machine.status)
    : []

  // One history entry for the search, not one per letter.
  const writeAddress = (text: string, by: MachineSort = sort) =>
    navigate(machinesListPath(text, by), { replace: true, state: TYPED })
  const sortBy = (by: MachineSort) => {
    clearTimeout(pending.current)
    void writeAddress(query, by)
  }
  const search = (text: string) => {
    setQuery(text)
    clearTimeout(pending.current)
    pending.current = setTimeout(() => void writeAddress(text), ADDRESS_DELAY_MS)
  }
  const clear = () => {
    setQuery('')
    clearTimeout(pending.current)
    void writeAddress('')
    field.current?.focus()
  }
  // Enter opens the one machine that matches: the front desk's quickest way
  // to it. With several, it puts the keyboard away so the list can be seen.
  const enter = () => {
    const only = theOnlyMatch(query, matching)
    if (!only) {
      field.current?.blur()
      return
    }
    clearTimeout(pending.current)
    // The search goes into the address first, so Back comes back to it.
    void Promise.resolve(writeAddress(query)).then(() =>
      navigate(machinePath(only.asset_id), { state: { backTo: machinesListPath(query, sort) } }),
    )
  }

  return (
    <main className="mx-auto w-full max-w-2xl py-6">
      <h1 className="mb-3 px-4 text-2xl font-semibold">Machines</h1>
      <SearchField query={query} fieldRef={field} onChange={search} onClear={clear} onSubmit={enter} />
      <Listing machines={machines} matching={matching} query={query} sort={sort} onSort={sortBy} onClear={clear} />
      <OpenAndClose />
    </main>
  )
}

function wideScreen(): boolean {
  return window.matchMedia?.('(min-width: 768px)').matches ?? false
}

function Listing({
  machines,
  matching,
  query,
  sort,
  onSort,
  onClear,
}: {
  machines: ReturnType<typeof useMachines>
  matching: readonly Machine[]
  query: string
  sort: MachineSort
  onSort: (sort: MachineSort) => void
  onClear: () => void
}) {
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
        <SearchResults query={query} matching={matching} total={machines.data.length} sort={sort} onSort={onSort} onClear={onClear} />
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
