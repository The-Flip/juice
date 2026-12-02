import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Power, PowerOff } from 'lucide-react'
import { useEffect, useId, useRef, useState } from 'react'
import { Link } from 'react-router'
import type { BulkOperation, OperationTarget } from '@/api/schema'
import { ApiError } from '@/api/client'
import { useSession } from '@/api/me'
import { previewQuery, startOperation, stopOperation } from '@/api/operations'
import { Button } from '@/components/ui/button'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog'
import type { Line } from '@/domain/commands'
import { machinePath } from '@/domain/machines'
import {
  askTitle,
  openAndClosePanel,
  planText,
  previewProblem,
  progressOf,
  progressText,
  startRefusalText,
  stopRefusalText,
  summaryOf,
  type HeardOperation,
  type OpenAndClose as Panel,
  type OperationKind,
  type PlanText,
  type StopButton,
} from '@/domain/operations'
import { useFloor, useHeardOperation, useMyOperation } from '@/floor/store'
import { useNow } from '@/lib/useNow'
import { cn } from '@/lib/utils'

/**
 * Turn all on and Turn all off, at the bottom of Machines (IA §3 item 3): a
 * confirmation from the server's preview, the run's progress in place of the
 * buttons, and what it did until someone dismisses it.
 */
export function OpenAndClose() {
  const session = useSession().data
  const heard = useHeardOperation()
  const mine = useMyOperation()
  const me = session?.kind === 'signed_in' ? session.actor : null
  const [problem, setProblem] = useState<string | null>(null)
  // The run juice has agreed to stop: it does so between machines.
  const [stopAskedFor, setStopAskedFor] = useState<string | null>(null)
  // A start confirmed here: bring its Stop into view once the run shows.
  const [reveal, setReveal] = useState(false)
  const queryClient = useQueryClient()
  const refused = (error: unknown, say: (error: unknown) => string) => {
    setProblem(say(error))
    // The refusal names the run already going: show that one.
    if (error instanceof ApiError && error.detail?.operation) useFloor.getState().takeOperation(error.detail.operation)
    // Ask who is looking again, so an ended session gets its banner.
    if (error instanceof ApiError && error.status === 401) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }
  const start = useMutation({
    mutationFn: startOperation,
    onMutate: () => setProblem(null),
    onSuccess: (operation) => {
      if (!operation) return
      useFloor.getState().startedHere(operation)
      setReveal(true)
    },
    onError: (error) => refused(error, startRefusalText),
  })
  const stop = useMutation({
    mutationFn: stopOperation,
    onMutate: () => setProblem(null),
    onSuccess: (operation, operationId) => {
      setStopAskedFor(operationId)
      if (operation) useFloor.getState().takeOperation(operation)
    },
    onError: (error) => refused(error, stopRefusalText),
  })

  if (!session) return null
  const panel = openAndClosePanel(session, heard, mine, stopAskedFor)
  // It ended before it was shown running: nothing to bring into view.
  if (reveal && panel.kind === 'shown' && panel.now.kind === 'buttons') setReveal(false)
  return (
    <OpenAndClosePanel
      panel={panel}
      me={me}
      line={start.isPending ? { text: 'Starting…', tone: 'progress' } : problem ? { text: problem, tone: 'problem' } : null}
      busy={start.isPending || stop.isPending}
      reveal={reveal}
      onRevealed={() => setReveal(false)}
      onStart={(kind) => start.mutate(kind)}
      onStop={(operationId) => stop.mutate(operationId)}
      onDismiss={() => {
        setProblem(null)
        useFloor.getState().dismissOperation()
      }}
    />
  )
}

/** What OpenAndClose shows, given everything it decided. Also drawn by /_states. */
export function OpenAndClosePanel({
  panel,
  me,
  line,
  busy,
  reveal = false,
  onRevealed = () => {},
  onStart,
  onStop,
  onDismiss,
}: {
  panel: Panel
  me: string | null
  /** "Starting…", or why a start or stop was refused. */
  line: Line | null
  busy: boolean
  /** Scroll Stop into view when the run shows: this person just started it. */
  reveal?: boolean
  onRevealed?: () => void
  onStart: (kind: OperationKind) => void
  onStop: (operationId: string) => void
  onDismiss: () => void
}) {
  const [asking, setAsking] = useState<OperationKind | null>(null)
  const heading = useId()
  // A run started elsewhere took the buttons away while the question was
  // open. The question goes with them, and doesn't come back when they do.
  if (asking !== null && (panel.kind !== 'shown' || panel.now.kind !== 'buttons')) setAsking(null)
  if (panel.kind === 'hidden') return null
  const { summary, now } = panel
  return (
    <section aria-labelledby={heading} className="mt-8 px-4 pb-6">
      <h2 id={heading} className="mb-3 text-lg font-semibold">
        Open and close
      </h2>
      {/* Always there, so a screen reader announces each change. */}
      <output className={cn('mb-3 block empty:hidden', line?.tone === 'problem' && 'font-medium text-destructive')}>{line?.text}</output>
      {summary && <Ended heard={summary} onDismiss={onDismiss} />}
      {(() => {
        switch (now.kind) {
          case 'buttons':
            return (
              <div className="grid grid-cols-2 gap-2">
                <Button variant="outline" className="min-h-12" disabled={busy} onClick={() => setAsking('all_on')}>
                  <Power aria-hidden />
                  Turn all on
                </Button>
                <Button variant="outline" className="min-h-12" disabled={busy} onClick={() => setAsking('all_off')}>
                  <PowerOff aria-hidden />
                  Turn all off
                </Button>
              </div>
            )
          case 'running':
            return (
              <Running
                operation={now.operation}
                me={me}
                stop={now.stop}
                busy={busy}
                reveal={reveal}
                onRevealed={onRevealed}
                onStop={onStop}
              />
            )
          default: {
            const unknown: never = now
            throw new Error(`unknown panel: ${JSON.stringify(unknown)}`)
          }
        }
      })()}
      <AlertDialog open={asking !== null} onOpenChange={(open) => !open && setAsking(null)}>
        {asking && <AskFirst kind={asking} onConfirm={() => onStart(asking)} />}
      </AlertDialog>
    </section>
  )
}

function Running({
  operation,
  me,
  stop,
  busy,
  reveal,
  onRevealed,
  onStop,
}: {
  operation: BulkOperation
  me: string | null
  stop: StopButton
  busy: boolean
  reveal: boolean
  onRevealed: () => void
  onStop: (operationId: string) => void
}) {
  const now = useNow(15_000)
  const stopButton = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    if (!reveal || !stopButton.current) return
    // Centred, so the sticky bottom bar can't cover it.
    const still = window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? true
    stopButton.current.scrollIntoView({ block: 'center', behavior: still ? 'auto' : 'smooth' })
    onRevealed()
  }, [reveal, onRevealed])
  const progress = progressOf(operation)
  const text = useId()
  return (
    <div className="space-y-3">
      <p id={text} className="font-medium">
        {progressText(operation, me, now)}
      </p>
      <progress
        aria-labelledby={text}
        value={progress.done}
        max={Math.max(progress.total, 1)}
        className="h-2 w-full overflow-hidden rounded-full [&::-moz-progress-bar]:bg-foreground [&::-webkit-progress-bar]:bg-muted [&::-webkit-progress-value]:bg-foreground"
      />
      {operation.current?.asset_id && (
        <p className="text-muted-foreground">
          Now: <MachineName target={operation.current} />
        </p>
      )}
      {stop === 'asked' && <p className="font-medium">Stopping after this machine…</p>}
      {stop !== 'not_allowed' && (
        <Button
          ref={stopButton}
          variant="outline"
          className="min-h-11 w-full"
          disabled={busy || stop === 'asked'}
          onClick={() => onStop(operation.operation_id)}
        >
          Stop
        </Button>
      )}
    </div>
  )
}

function Ended({ heard, onDismiss }: { heard: HeardOperation; onDismiss: () => void }) {
  const summary = summaryOf(heard)
  const skipped = useId()
  return (
    <div className="mb-3 space-y-3 rounded-md border p-3">
      <p className={cn('font-medium', summary.tone === 'problem' && 'text-destructive')}>{summary.headline}</p>
      {summary.failed.length > 0 && (
        <ul aria-label={summary.failedLabel} className="space-y-1">
          {summary.failed.map((failure) => (
            <li key={`${failure.asset_id ?? ''}${failure.name}`}>
              <MachineName target={failure} />: {failure.error}
            </li>
          ))}
        </ul>
      )}
      {summary.skipped.length > 0 && (
        <div>
          <p id={skipped} className="font-medium">
            Skipped
          </p>
          <ul aria-labelledby={skipped} className="space-y-1 text-muted-foreground">
            {summary.skipped.map((group) => (
              <li key={group.why}>
                {group.why} ({group.count})
                {group.machines.length > 0 && ': '}
                {group.machines.map((machine, index) => (
                  <span key={machine.asset_id ?? machine.name}>
                    {index > 0 && ', '}
                    <MachineName target={machine} />
                  </span>
                ))}
              </li>
            ))}
          </ul>
        </div>
      )}
      <Button variant="outline" className="min-h-11 w-full" onClick={onDismiss}>
        Dismiss
      </Button>
    </div>
  )
}

/** A machine's name, linked to its page; an empty outlet's label, as it is. */
function MachineName({ target }: { target: OperationTarget }) {
  if (target.asset_id === null) return <>{target.name}</>
  return (
    <Link to={machinePath(target.asset_id)} className="underline underline-offset-2">
      {target.name}
    </Link>
  )
}

/** The confirmation: what a start would do now, from the server's preview. */
function AskFirst({ kind, onConfirm }: { kind: OperationKind; onConfirm: () => void }) {
  const preview = useQuery(previewQuery(kind))
  const queryClient = useQueryClient()
  // Ask who is looking again, so an ended session gets its banner.
  const sessionEnded = preview.error instanceof ApiError && preview.error.status === 401
  useEffect(() => {
    if (sessionEnded) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, queryClient])
  const text = preview.data ? planText(preview.data) : null
  return (
    <AlertDialogContent>
      <AlertDialogTitle>{askTitle(kind)}</AlertDialogTitle>
      <AlertDialogDescription asChild>
        <div className="space-y-2">
          {text ? (
            <PlanDetails text={text} />
          ) : preview.isError && !preview.isFetching ? (
            <p className="font-medium text-foreground">{previewProblem(preview.error)}</p>
          ) : (
            <p>Checking the floor…</p>
          )}
        </div>
      </AlertDialogDescription>
      <AlertDialogFooter>
        <AlertDialogCancel>{text && !text.confirm ? 'Close' : 'Cancel'}</AlertDialogCancel>
        {preview.isError && !preview.isFetching && (
          <Button variant="outline" onClick={() => void preview.refetch()}>
            Try again
          </Button>
        )}
        {text?.confirm && <AlertDialogAction onClick={onConfirm}>{text.confirm}</AlertDialogAction>}
      </AlertDialogFooter>
    </AlertDialogContent>
  )
}

/** What a start would do, and the games in play it leaves on. Also drawn by /_states. */
export function PlanDetails({ text }: { text: PlanText }) {
  const inPlay = useId()
  return (
    <>
      <p>{text.does}</p>
      {text.skips && <p>{text.skips}</p>}
      {text.inPlay.length > 0 && (
        <>
          <p id={inPlay} className="font-medium text-foreground">
            Being played, so left on
          </p>
          <ul aria-labelledby={inPlay} className="list-disc pl-5 text-foreground">
            {text.inPlay.map((name) => (
              <li key={name}>{name}</li>
            ))}
          </ul>
        </>
      )}
    </>
  )
}
