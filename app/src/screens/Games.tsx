import { useEffect, useRef, useState } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router'
import type { Game } from '@/domain/games'
import { useGames } from '@/api/games'
import { LoadError } from '@/components/LoadError'
import { SearchField, SearchResults } from '@/components/GameSearch'
import { OpenAndClose } from '@/components/OpenAndClose'
import { useLiveStatuses } from '@/floor/store'
import { gamePath, gameSortFrom, gamesSorted, type GameSort } from '@/domain/games'
import { gamesListPath, gamesMatching, theOnlyMatch } from '@/domain/search'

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
 * The Games spoke (`/games`, IA §4): every game with its status, A–Z
 * or sorted by status or year, and a search to find one.
 */
export function Games() {
  const games = useGames()
  const [params] = useSearchParams()
  const location = useLocation()
  const navigate = useNavigate()
  // Typed into here, and copied to the address so Back from a game
  // returns to the same search. Not read back from it while typing: the
  // address catching up would move the cursor.
  const [query, setQuery] = useState(() => params.get('q') ?? '')
  const field = useRef<HTMLInputElement>(null)
  const pending = useRef<ReturnType<typeof setTimeout>>(undefined)

  // Somewhere else sent this screen to a new address (Games in the bar,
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

  // In the address, so Back from a game comes back to it.
  const sort = gameSortFrom(params.get('sort'))
  // By status, the order follows the stream: the same status the rows show.
  const live = useLiveStatuses(sort === 'status')
  const matching = games.data
    ? gamesSorted(gamesMatching(games.data, query), sort, (game) => live[game.asset_id] ?? game.status)
    : []

  // One history entry for the search, not one per letter.
  const writeAddress = (text: string, by: GameSort = sort) =>
    navigate(gamesListPath(text, by), { replace: true, state: TYPED })
  const sortBy = (by: GameSort) => {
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
  // Enter opens the one game that matches: the front desk's quickest way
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
      navigate(gamePath(only.asset_id), { state: { backTo: gamesListPath(query, sort) } }),
    )
  }

  return (
    <main className="mx-auto w-full max-w-2xl py-6">
      <h1 className="mb-3 px-4 text-2xl font-semibold">Games</h1>
      <SearchField query={query} fieldRef={field} onChange={search} onClear={clear} onSubmit={enter} />
      <Listing games={games} matching={matching} query={query} sort={sort} onSort={sortBy} onClear={clear} />
      <OpenAndClose />
    </main>
  )
}

function wideScreen(): boolean {
  return window.matchMedia?.('(min-width: 768px)').matches ?? false
}

function Listing({
  games,
  matching,
  query,
  sort,
  onSort,
  onClear,
}: {
  games: ReturnType<typeof useGames>
  matching: readonly Game[]
  query: string
  sort: GameSort
  onSort: (sort: GameSort) => void
  onClear: () => void
}) {
  // The list, when there is one; a refetch that fails keeps showing it under the error.
  if (games.data) {
    if (games.data.length === 0) {
      return (
        <>
          {games.isError && <Failed games={games} />}
          <p className="mt-4 px-4 text-muted-foreground">No games are assigned yet.</p>
        </>
      )
    }
    return (
      <>
        {games.isError && <Failed games={games} />}
        <SearchResults query={query} matching={matching} total={games.data.length} sort={sort} onSort={onSort} onClear={onClear} />
      </>
    )
  }
  // As in the shell: a retry after an error puts the query back to pending, and
  // the error must stay on screen (saying it is retrying) rather than blink to
  // "Loading" and back.
  if (games.isError || games.errorUpdateCount > 0) return <Failed games={games} />
  return <p className="mt-4 px-4 text-muted-foreground">Loading games…</p>
}

function Failed({ games }: { games: ReturnType<typeof useGames> }) {
  return (
    <div className="mt-4">
      <LoadError error={games.error} retrying={games.isFetching} />
    </div>
  )
}
