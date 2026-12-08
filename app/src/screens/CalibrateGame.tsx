import { useMutation, useQueryClient } from '@tanstack/react-query'
import { ChevronLeft } from 'lucide-react'
import { Link, useParams } from 'react-router'
import { calibrationKey, changeSession, takeCalibration, useCalibrationDetail, type SessionAsk } from '@/api/calibration'
import { ApiError, requestProblem } from '@/api/client'
import { useGame } from '@/api/games'
import type { CalibrationDetail, CalibrationSession } from '@/api/schema'
import { CalibrationGate } from '@/components/CalibrationGate'
import { LoadError } from '@/components/LoadError'
import { StatusChip } from '@/components/StatusChip'
import { Button } from '@/components/ui/button'
import {
  CALIBRATION_LABELS,
  minutesHeld,
  notCounting,
  otherLabels,
  refusalText,
  segmentLine,
  sessionClock,
  thresholdsText,
} from '@/domain/calibration'
import { activityNote, type Game } from '@/domain/games'
import { statusLabel } from '@/domain/status'
import { useGameNow } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/**
 * Calibrating one game (`/calibration/:asset_id`, docs/app-v2/calibration.md):
 * what juice sees it doing now, a session to start, stop, switch or discard
 * with its clock, the minutes held, and its recent sessions.
 */
export function CalibrateGame() {
  const { assetId = '' } = useParams()
  return (
    <main className="mx-auto w-full max-w-2xl px-4 pt-1 pb-6">
      <Link to="/calibration" className="-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground">
        <ChevronLeft aria-hidden className="size-5" />
        Calibration
      </Link>
      <CalibrationGate>
        <Body assetId={assetId} />
      </CalibrationGate>
    </main>
  )
}

function Body({ assetId }: { assetId: string }) {
  const detail = useCalibrationDetail(assetId)
  if (detail.data) {
    return (
      <>
        {detail.isError && <LoadError error={detail.error} retrying={detail.isFetching} />}
        <Details detail={detail.data} saidUnreachable={detail.isError} />
      </>
    )
  }
  if (detail.error instanceof ApiError && detail.error.code === 'unknown_machine') {
    return (
      <>
        <h1 className="text-2xl font-semibold break-words">No game {assetId} on the floor</h1>
        <p className="mt-2 text-muted-foreground">Only a game on an outlet can be labelled. Calibration lists every one.</p>
      </>
    )
  }
  if (detail.isError) return <LoadError error={detail.error} retrying={detail.isFetching} />
  return <p className="mt-2 text-muted-foreground">Loading the game’s calibration…</p>
}

/** `saidUnreachable`: the calibration's own read failed and says so above. */
function Details({ detail, saidUnreachable }: { detail: CalibrationDetail; saidUnreachable: boolean }) {
  // The game's status, live, for what juice sees it doing and whether a session is counting.
  const gameRead = useGame(detail.asset_id)
  const game = gameRead.data
  return (
    <div className="space-y-6">
      <h1 className="text-2xl font-semibold break-words">
        <Link to={`/m/${detail.asset_id}`} className="underline underline-offset-4">
          {detail.name}
        </Link>
      </h1>
      <section aria-label="Now" className="space-y-1">
        {/* A failed read says so, beside the status it last had if it had one;
            once, when the calibration's read failed too and said it above. */}
        {gameRead.isError && !saidUnreachable && <LoadError error={gameRead.error} retrying={gameRead.isFetching} />}
        {game ? (
          <SeenAs read={game} />
        ) : (
          !gameRead.isError && <p className="text-lg text-muted-foreground">Loading what juice sees…</p>
        )}
        <details>
          <summary className="min-h-11 cursor-pointer py-2 text-muted-foreground">How juice tells</summary>
          <p>{thresholdsText(detail.thresholds)}</p>
        </details>
      </section>
      {detail.metered ? (
        <Labelling detail={detail} game={game ?? null} gameUnread={gameRead.isError && !game} />
      ) : (
        <p className="font-medium">It has no meter, so there is nothing to label.</p>
      )}
      {detail.metered && <MinutesHeld detail={detail} />}
      <Recent detail={detail} />
    </div>
  )
}

function SeenAs({ read }: { read: Game }) {
  const game = useGameNow(read)
  // Why juice can't say more, when it can't: "Uncalibrated: play time not measurable".
  const why = activityNote(game)
  return (
    <>
      <p className="text-lg">
        juice sees it as <StatusChip status={game.status} />
      </p>
      {why && <p className="text-muted-foreground">{why}</p>}
    </>
  )
}

function Labelling({ detail, game, gameUnread }: { detail: CalibrationDetail; game: Game | null; gameUnread: boolean }) {
  const queryClient = useQueryClient()
  const change = useMutation({
    mutationFn: (ask: SessionAsk) => changeSession(detail.asset_id, ask),
    onSuccess: (answer) => takeCalibration(queryClient, answer),
    onError: (error) => {
      const problem = requestProblem(error).kind
      // Ask who is looking again, so the shell says the session ended and offers to sign in.
      if (problem === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
      // juice refused for a reason of its own ("no calibration session is running"):
      // what is shown is out of date, perhaps ended on another device.
      if (problem === 'answered') void queryClient.invalidateQueries({ queryKey: calibrationKey(detail.asset_id) })
    },
  })
  const sending = change.isPending
  const refused = change.isError ? <p role="alert" className="font-medium">{refusalText(change.error)}</p> : null

  if (detail.session === null) {
    return (
      <div className="space-y-3">
        <fieldset>
          <legend className="mb-2 font-semibold">Start collecting data for:</legend>
          <div className="grid grid-cols-3 gap-2">
            {CALIBRATION_LABELS.map((label) => (
              <Button
                key={label}
                className="min-h-12 bg-start text-white hover:bg-start/90"
                disabled={sending}
                onClick={() => change.mutate({ change: 'start', label })}
              >
                {statusLabel(label)}
              </Button>
            ))}
          </div>
        </fieldset>
        {refused}
      </div>
    )
  }
  return (
    <section aria-label="Labelling" className="space-y-3 rounded-md border p-4">
      <Running session={detail.session} />
      {game && <NotCounting read={game} />}
      {gameUnread && <p className="font-medium">Can’t tell whether it is counting: juice couldn’t read the game.</p>}
      <div className="grid grid-cols-2 gap-2">
        <Button className="min-h-12" disabled={sending} onClick={() => change.mutate({ change: 'stop' })}>
          Stop
        </Button>
        <Button variant="outline" className="min-h-12" disabled={sending} onClick={() => change.mutate({ change: 'cancel' })}>
          Discard
        </Button>
        {/* A row each: "Switch to Abandoned" fills half a phone. */}
        {otherLabels(detail.session.label).map((label) => (
          <Button
            key={label}
            variant="outline"
            className="col-span-2 min-h-12"
            disabled={sending}
            onClick={() => change.mutate({ change: 'start', label })}
          >
            Switch to {statusLabel(label)}
          </Button>
        ))}
      </div>
      {refused}
    </section>
  )
}

/** The running label and its clock, the one part of the screen redrawn every second. */
function Running({ session }: { session: CalibrationSession }) {
  const now = useNow(1_000)
  return (
    <div className="flex items-baseline justify-between gap-4">
      <p className="text-2xl font-semibold">{statusLabel(session.label)}</p>
      <p className="text-3xl font-semibold tabular-nums">{sessionClock(session.started_at, now)}</p>
    </div>
  )
}

function NotCounting({ read }: { read: Game }) {
  const reason = notCounting(useGameNow(read).status)
  return reason ? <p className="font-medium">{reason}</p> : null
}

function MinutesHeld({ detail }: { detail: CalibrationDetail }) {
  return (
    <div>
      <h2 className="mb-2 font-semibold">Minutes held</h2>
      <ul aria-label="Minutes held" className="grid grid-cols-3 gap-2">
        {CALIBRATION_LABELS.map((label) => (
          <li key={label} className="rounded-md border p-2">
            <span className="block text-sm text-muted-foreground">{statusLabel(label)}</span>
            <span className="block text-lg font-semibold tabular-nums">{minutesHeld(detail.seconds[label])} min</span>
          </li>
        ))}
      </ul>
    </div>
  )
}

function Recent({ detail }: { detail: CalibrationDetail }) {
  const now = useNow()
  if (detail.segments.length === 0) return null
  return (
    <div>
      <h2 className="mb-2 font-semibold">Recent sessions</h2>
      <ul aria-label="Recent sessions" className="divide-y border-y">
        {detail.segments.map((segment) => {
          const line = segmentLine(segment, now)
          return (
            <li key={segment.segment_id} className="py-2">
              <span className="flex items-baseline justify-between gap-3">
                <span className="font-medium">{line.label}</span>
                <span className="text-right text-sm">{line.outcome}</span>
              </span>
              <span className="block text-sm text-muted-foreground tabular-nums">{line.ran}</span>
            </li>
          )
        })}
      </ul>
    </div>
  )
}
