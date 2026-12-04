import { ChevronDown, Search, X } from 'lucide-react'
import type { FormEvent, Ref } from 'react'
import type { Game } from '@/domain/games'
import { GameRow } from '@/components/GameRow'
import { Button } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { GAME_SORTS, gameSortFrom, sortLabel, type GameSort } from '@/domain/games'
import { gamesListPath, nothingMatches, searchSummary } from '@/domain/search'
import { cn } from '@/lib/utils'

/** The search field on Games (IA §4): name or asset tag, with its own clear button. */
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
          aria-label="Search games"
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
 * What a search found: a line saying how many, then the games; or that
 * nothing matched, with Clear. `total` is how many games there are.
 * `matching` comes in the order `sort` asks for; the menu beside the count
 * changes it.
 */
export function SearchResults({
  query,
  matching,
  total,
  sort,
  onSort,
  onClear,
}: {
  query: string
  matching: readonly Game[]
  total: number
  sort: GameSort
  onSort: (sort: GameSort) => void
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
        {none ? (
          <Button variant="outline" className="min-h-11" onClick={onClear}>
            Clear
          </Button>
        ) : (
          <SortMenu sort={sort} onSort={onSort} />
        )}
      </div>
      {!none && (
        <ul aria-label="Games" className="divide-y border-y sm:rounded-md sm:border-x">
          {matching.map((game) => (
            <GameRow key={game.asset_id} game={game} backTo={gamesListPath(query, sort)} />
          ))}
        </ul>
      )}
    </>
  )
}

/** How the list is sorted, and a menu to change it. `open` is for /_states, to draw it open. */
export function SortMenu({ sort, onSort, open }: { sort: GameSort; onSort: (sort: GameSort) => void; open?: boolean }) {
  return (
    <DropdownMenu open={open} modal={open === undefined}>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" className="min-h-11 shrink-0">
          Sort: {sortLabel(sort)}
          <ChevronDown aria-hidden />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-40">
        <DropdownMenuRadioGroup value={sort} onValueChange={(value) => onSort(gameSortFrom(value))}>
          {GAME_SORTS.map((option) => (
            <DropdownMenuRadioItem key={option} value={option}>
              {sortLabel(option)}
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
