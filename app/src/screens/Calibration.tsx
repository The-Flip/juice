import { Link, useLocation } from 'react-router'
import { useCalibrationList } from '@/api/calibration'
import { useSession } from '@/api/me'
import type { CalibrationRow, CalibrationSession } from '@/api/schema'
import { LoadError } from '@/components/LoadError'
import { Button } from '@/components/ui/button'
import { CALIBRATION_LABELS, minutesCell, restingNote, sessionNote } from '@/domain/calibration'
import { signInHref, type Session } from '@/domain/session'
import { statusLabel } from '@/domain/status'
import { useNow } from '@/lib/useNow'

/**
 * Calibration (`/calibration`), from the gear menu, for those who can control
 * power (docs/app-v2/calibration.md): every game on the floor, with the
 * minutes of labelled power data juice holds for it, by label.
 */
export function Calibration() {
  const session = useSession()
  return (
    <main className="mx-auto w-full max-w-2xl py-3 md:px-4">
      <h1 className="mb-3 px-4 text-xl font-semibold md:px-0">Calibration</h1>
      {session.data && <ForWhoIsLooking session={session.data} />}
    </main>
  )
}

function ForWhoIsLooking({ session }: { session: Session }) {
  const here = useLocation()
  switch (session.kind) {
    case 'signed_in':
      return session.canControlPower ? (
        <TheGames />
      ) : (
        <p className="px-4 md:px-0">Calibration is for those who can control power.</p>
      )
    case 'visitor':
    case 'ended':
      return (
        <div className="flex flex-col items-start gap-3 px-4 md:px-0">
          <p>Sign in to see calibration.</p>
          <Button asChild>
            <a href={signInHref(here.pathname)}>Sign in</a>
          </Button>
        </div>
      )
    default: {
      const unknown: never = session
      throw new Error(`unknown session: ${JSON.stringify(unknown)}`)
    }
  }
}

function TheGames() {
  const list = useCalibrationList()
  if (!list.data) {
    if (list.isError) return <LoadError error={list.error} retrying={list.isFetching} />
    return <p className="px-4 text-muted-foreground md:px-0">Loading calibration…</p>
  }
  if (list.data.machines.length === 0) {
    return <p className="px-4 text-muted-foreground md:px-0">No games are on the floor.</p>
  }
  return (
    <div className="space-y-3">
      {list.isError && <LoadError error={list.error} retrying={list.isFetching} />}
      <p className="px-4 text-muted-foreground md:px-0">
        Minutes of power data labelled with what each game was doing, to teach juice to tell them apart.
      </p>
      <GameTable games={list.data.machines} />
    </div>
  )
}

function GameTable({ games }: { games: readonly CalibrationRow[] }) {
  return (
    <table aria-label="Calibration data" className="w-full border-y text-left md:rounded-md md:border">
      <thead className="text-sm text-muted-foreground">
        <tr>
          <th scope="col" className="px-4 py-2 font-medium">
            Game
          </th>
          {CALIBRATION_LABELS.map((label) => (
            <th key={label} scope="col" className="w-0 px-2 py-2 text-right font-medium whitespace-nowrap last:pr-4">
              {statusLabel(label)}
            </th>
          ))}
        </tr>
      </thead>
      <tbody className="divide-y border-t">
        {games.map((game) => {
          const note = restingNote(game)
          return (
            <tr key={game.asset_id} className={game.metered ? '' : 'text-muted-foreground'}>
              <td className="max-w-0 px-4 py-2">
                <Link to={`/m/${game.asset_id}`} className="block truncate font-semibold underline-offset-4 hover:underline">
                  {game.name}
                </Link>
                {game.session ? (
                  <SessionNote session={game.session} />
                ) : (
                  note && <span className="block truncate text-sm text-muted-foreground">{note}</span>
                )}
              </td>
              {CALIBRATION_LABELS.map((label) => (
                <td key={label} className="px-2 py-2 text-right tabular-nums last:pr-4">
                  {minutesCell(game, label)}
                </td>
              ))}
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

/** A running session's label and clock: the one part of the table that redraws every second. */
function SessionNote({ session }: { session: CalibrationSession }) {
  const now = useNow(1_000)
  return <span className="block truncate text-sm text-muted-foreground">{sessionNote(session, now)}</span>
}
