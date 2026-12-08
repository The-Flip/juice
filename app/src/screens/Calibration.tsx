import { Link } from 'react-router'
import { useCalibrationList } from '@/api/calibration'
import type { CalibrationRow, CalibrationSession } from '@/api/schema'
import { LoadError } from '@/components/LoadError'
import { CalibrationGate } from '@/components/CalibrationGate'
import { CALIBRATION_LABELS, inListOrder, minutesCell, restingNote, sessionNote } from '@/domain/calibration'
import { statusLabel } from '@/domain/status'
import { useNow } from '@/lib/useNow'

/**
 * Calibration (`/calibration`), from the gear menu, for those who can control
 * power (docs/app-v2/calibration.md): every game on the floor, with the
 * minutes of labelled power data juice holds for it, by label.
 */
export function Calibration() {
  return (
    <main className="mx-auto w-full max-w-2xl py-3 md:px-4">
      <h1 className="mb-3 px-4 text-xl font-semibold md:px-0">Calibration</h1>
      <CalibrationGate>
        <TheGames />
      </CalibrationGate>
    </main>
  )
}

function TheGames() {
  const list = useCalibrationList()
  if (!list.data) {
    if (list.isError) return <LoadError error={list.error} retrying={list.isFetching} />
    return <p className="px-4 text-muted-foreground md:px-0">Loading calibration…</p>
  }
  return (
    <div className="space-y-3">
      {list.isError && <LoadError error={list.error} retrying={list.isFetching} />}
      {list.data.machines.length === 0 ? (
        <p className="px-4 text-muted-foreground md:px-0">No games are on the floor.</p>
      ) : (
        <>
          <p className="px-4 text-muted-foreground md:px-0">
            Minutes of power data labelled with what each game was doing, to teach juice to tell them apart.
          </p>
          <GameTable games={list.data.machines} />
        </>
      )}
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
          {/* On its side, so a column is as wide as its numbers and the names keep the room. */}
          {CALIBRATION_LABELS.map((label) => (
            <th key={label} scope="col" className="w-0 px-2 py-2 align-bottom font-medium">
              <span className="ml-auto block rotate-180 whitespace-nowrap [writing-mode:vertical-rl]">{statusLabel(label)}</span>
            </th>
          ))}
        </tr>
      </thead>
      <tbody className="divide-y border-t">
        {inListOrder(games).map((game) => {
          const note = restingNote(game)
          return (
            // The whole row opens the game's calibration: its name's link covers it, and
            // it is a tap target, so no shorter than 44 px.
            <tr key={game.asset_id} className={`relative h-11 hover:bg-muted ${game.metered ? '' : 'text-muted-foreground'}`}>
              <td className="max-w-0 px-4 py-2">
                <Link to={`/calibration/${game.asset_id}`} className="block truncate font-semibold after:absolute after:inset-0">
                  {game.name}
                </Link>
                {game.session ? (
                  <SessionNote session={game.session} />
                ) : (
                  note && <span className="block truncate text-sm text-muted-foreground">{note}</span>
                )}
              </td>
              {CALIBRATION_LABELS.map((label) => (
                <td key={label} className="px-2 py-2 text-right tabular-nums">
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
