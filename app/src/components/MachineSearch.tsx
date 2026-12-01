import { Search, X } from 'lucide-react'
import type { FormEvent, Ref } from 'react'
import type { Machine } from '@/api/schema'
import { MachineRow } from '@/components/MachineRow'
import { Button } from '@/components/ui/button'
import { machinesListPath, nothingMatches, searchSummary } from '@/domain/search'
import { cn } from '@/lib/utils'

/** The search field on Machines (IA §4): name or asset tag, with its own clear button. */
export function SearchField({
  query,
  fieldRef,
  onChange,
  onClear,
  onSubmit,
}: {
  query: string
  fieldRef?: Ref<HTMLInputElement>
  onChange: (query: string) => void
  onClear: () => void
  onSubmit: () => void
}) {
  const submit = (event: FormEvent) => {
    event.preventDefault()
    onSubmit()
  }
  return (
    <search className="block px-4">
      <form onSubmit={submit} className="relative">
        <Search aria-hidden className="pointer-events-none absolute top-1/2 left-3 size-5 -translate-y-1/2 text-muted-foreground" />
        <input
          ref={fieldRef}
          type="search"
          aria-label="Search machines"
          placeholder="Name or asset tag"
          value={query}
          onChange={(event) => onChange(event.target.value)}
          autoComplete="off"
          enterKeyHint="go"
          // The browser's own clear button is hidden: ours is 44 px and the same everywhere.
          className="h-12 w-full rounded-md border border-input bg-background pr-12 pl-10 text-base outline-none focus-visible:ring-2 focus-visible:ring-ring [&::-webkit-search-cancel-button]:appearance-none"
        />
        {query && (
          <Button
            type="button"
            variant="ghost"
            size="icon"
            aria-label="Clear search"
            onClick={onClear}
            className="absolute top-1/2 right-0.5 size-11 -translate-y-1/2"
          >
            <X aria-hidden className="size-5" />
          </Button>
        )}
      </form>
    </search>
  )
}

/**
 * What a search found: a line saying how many, then the machines; or that
 * nothing matched, with Clear. `total` is how many machines there are.
 */
export function SearchResults({
  query,
  matching,
  total,
  onClear,
}: {
  query: string
  matching: readonly Machine[]
  total: number
  onClear: () => void
}) {
  const none = nothingMatches(query, matching)
  return (
    <>
      {/* One line, always there, so a screen reader hears each change as you type. */}
      <div className="mt-2 flex min-h-11 items-center gap-3 px-4">
        <output className={cn('block min-w-0 flex-1 break-words', none ? 'font-medium' : 'text-muted-foreground')}>
          {searchSummary(query, matching.length, total)}
        </output>
        {none && (
          <Button variant="outline" className="min-h-11" onClick={onClear}>
            Clear
          </Button>
        )}
      </div>
      {!none && (
        <ul aria-label="Machines" className="divide-y border-y sm:rounded-md sm:border-x">
          {matching.map((machine) => (
            <MachineRow key={machine.asset_id} machine={machine} backTo={machinesListPath(query)} />
          ))}
        </ul>
      )}
    </>
  )
}
