import { ChevronLeft } from 'lucide-react'
import { Link, useLocation, useParams } from 'react-router'
import type { Game as GameData } from '@/domain/games'
import { useGame } from '@/api/games'
import { LoadError } from '@/components/LoadError'
import { GameActions } from '@/components/GameActions'
import { GameStatus } from '@/components/GameStatus'
import { LazyPowerGraph } from '@/components/LazyPowerGraph'
import { RecentEvents } from '@/components/RecentEvents'
import { useSession } from '@/api/me'
import { backToGames } from '@/domain/search'
import { identityText, gameLoadProblem, twoOutletsText, whereItIsPluggedIn } from '@/domain/games'
import { useConnection, useLastTickWhileDown, useGameNow } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/** A game's page (`/m/:asset_id`, IA §4 "Game"): what it is doing now, and since when, and switching it. */
export function Game() {
  const { assetId = '' } = useParams()
  const game = useGame(assetId)
  // Up to Games as it was left, search and all, when that is where you came from.
  const up = backToGames(useLocation().state)
  return (
    <main className="mx-auto w-full max-w-2xl px-4 pt-1 pb-6">
      <Link to={up} className="-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground">
        <ChevronLeft aria-hidden className="size-5" />
        Games
      </Link>
      <Body assetId={assetId} game={game} />
    </main>
  )
}

function Body({ assetId, game }: { assetId: string; game: ReturnType<typeof useGame> }) {
  if (game.data) {
    return (
      <>
        {game.isError && <LoadError error={game.error} retrying={game.isFetching} />}
        <Details game={game.data} readAt={game.dataUpdatedAt} />
      </>
    )
  }
  // As on Games: a retry after an error goes back to pending; keep the error up.
  if (game.isError || game.errorUpdateCount > 0) {
    return <Problem assetId={assetId} game={game} />
  }
  return <p className="mt-2 text-muted-foreground">Loading…</p>
}

function Problem({ assetId, game }: { assetId: string; game: ReturnType<typeof useGame> }) {
  const session = useSession()
  const problem = gameLoadProblem(game.error)
  switch (problem) {
    case 'no_such_game':
      return (
        <>
          <h1 className="text-2xl font-semibold break-words">No game {assetId}</h1>
          <p className="mt-2 text-muted-foreground">Nothing in juice has that asset tag. Games lists every one.</p>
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
      return <LoadError error={game.error} retrying={game.isFetching} />
    default: {
      const unknown: never = problem
      throw new Error(`unknown load problem: ${String(unknown)}`)
    }
  }
}

function Details({ game: read, readAt }: { game: GameData; readAt: number }) {
  const game = useGameNow(read)
  // With the stream down, the page says how old what it shows is: the later of
  // the read and the last tick. Not while connecting: the banner covers a
  // stream that never comes up, and the line would flash on every load.
  const down = useConnection() === 'down'
  const lastTick = useLastTickWhileDown()
  const now = useNow()
  const wiring = whereItIsPluggedIn(game)
  return (
    <>
      {/* In full, however long: this is the one place the name is never clipped. */}
      <h1 className="text-2xl font-semibold break-words">{game.name}</h1>
      <p className="text-muted-foreground">{identityText(game)}</p>
      {/* Above the status, so the status stays in view as a command changes it. */}
      <div className="mt-4 empty:hidden">
        <GameActions game={game} readAt={readAt} />
      </div>
      <div className="mt-4">
        <GameStatus game={game} now={now} asOf={down ? Math.max(readAt, lastTick ?? 0) : null} />
      </div>
      {wiring && (
        <p className="mt-4 text-muted-foreground">
          <Link to={wiring.path} className="inline-flex min-h-11 items-center underline underline-offset-4">
            {wiring.text}
          </Link>
        </p>
      )}
      <div className="mt-6">
        <LazyPowerGraph assetId={game.asset_id} name={game.name} />
      </div>
      <div className="mt-6 empty:hidden">
        <RecentEvents assetId={game.asset_id} />
      </div>
    </>
  )
}
