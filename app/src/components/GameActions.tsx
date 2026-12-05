import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Lock, LockOpen, Power, PowerOff, RotateCcw } from 'lucide-react'
import { useId, useState, type ReactNode } from 'react'
import type { Game } from '@/domain/games'
import { requestProblem } from '@/api/client'
import { pressKey, sendCommand, useLatestPress } from '@/api/commands'
import { changeLock, lockKey, takeGame, useLatestLockChange, type LockAsk } from '@/api/locks'
import { useSession } from '@/api/me'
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
import {
  askFirstText,
  asksFirst,
  currentCommand,
  isSending,
  NOT_ALLOWED_TEXT,
  gameActions,
  newerNotice,
  pressNotice,
  shownLine,
  type Kind,
  type Line,
  type GameActions as Actions,
} from '@/domain/commands'
import { lockNotice, lockQuestion, MAX_LOCK_MESSAGE } from '@/domain/locks'
import { useFloor, useHeardCommand } from '@/floor/store'
import { useNow } from '@/lib/useNow'
import { cn } from '@/lib/utils'

/**
 * On, Off, Reboot and Lock for one game, or Unlock for a locked one, and what
 * its command is doing (IA §4 "Game" item 2). `readAt` is when `game` was read, to tell what the
 * read says from what the stream has said since.
 */
export function GameActions({ game, readAt }: { game: Game; readAt: number }) {
  const session = useSession().data
  const heard = useHeardCommand(game.asset_id)
  const command = currentCommand(game, readAt, heard)
  const me = session?.kind === 'signed_in' ? session.actor : null
  // The press is kept per game, not here: a sheet switched to another
  // game mid-press, and back, finds it still sending or answered.
  const press = useLatestPress(pressKey(game.asset_id))
  // Kept per game for the same reason.
  const lockChange = useLatestLockChange(game.asset_id)
  const changingLock = lockChange?.answer === 'waiting'
  const sending = isSending(press) || changingLock
  const now = useNow(10_000)
  const queryClient = useQueryClient()
  // Ask who is looking again, so an ended session gets its banner.
  const askWhoAgain = (error: unknown) => {
    if (requestProblem(error).kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
  }
  const send = useMutation({
    mutationKey: pressKey(game.asset_id),
    // Sent now or refused now, never held: by default a press made while the
    // browser thinks it's offline waits, and goes out whenever the network is
    // back, switching a game minutes after anyone asked.
    networkMode: 'always',
    mutationFn: (kind: Kind) => sendCommand(game.asset_id, kind),
    onMutate: () => useFloor.getState().dismissCommand(game.asset_id),
    onSuccess: (answer) => {
      if (answer.kind === 'accepted') useFloor.getState().takeAccepted(game.asset_id, answer.accepted, me)
    },
    onError: askWhoAgain,
  })
  const lock = useMutation({
    mutationKey: lockKey(game.asset_id),
    // As a press: now or refused now.
    networkMode: 'always',
    mutationFn: (ask: LockAsk) => changeLock(game.asset_id, ask),
    onSuccess: (answer) => takeGame(queryClient, answer),
    onError: askWhoAgain,
  })

  if (!session) return null
  const actions = gameActions(game, command, session)
  return (
    <ActionsPanel
      game={game}
      actions={actions}
      line={shownLine(newerNotice(pressNotice(press, now), lockNotice(lockChange, now)), command, me, sending)}
      sending={sending}
      onPress={(kind) => send.mutate(kind)}
      onLock={(ask) => lock.mutate(ask)}
    />
  )
}

/** What GameActions shows, given everything it decided. Also drawn by /_states. */
export function ActionsPanel({
  game,
  actions,
  line,
  sending,
  onPress,
  onLock,
}: {
  game: Game
  actions: Actions
  line: Line | null
  sending: boolean
  onPress: (kind: Kind) => void
  onLock: (ask: LockAsk) => void
}) {
  const [asking, setAsking] = useState<Exclude<Kind, 'turn_on'> | null>(null)
  // Which way the lock asked about would pin the game.
  const [askingLock, setAskingLock] = useState<'on' | 'off' | null>(null)
  // The question goes the moment its answer could no longer be sent: someone
  // else's command greyed the buttons while it was open, or someone else
  // locked the game, which takes the buttons away.
  const offered = actions.kind === 'buttons' && !sending ? actions : null
  const stillAsking = asking !== null && offered?.enabled[asking] ? asking : null
  // And the lock's, the moment the game is no longer the way it would pin it.
  const stillAskingLock = askingLock !== null && offered?.lockAs === askingLock ? askingLock : null
  // Gone for good, and before anything below returns early: closing it isn't
  // the user's doing, so nothing else forgets it, and it would come back by
  // itself once the game was as it had been.
  if (asking !== null && stillAsking === null) setAsking(null)
  if (askingLock !== null && stillAskingLock === null) setAskingLock(null)
  switch (actions.kind) {
    case 'hidden':
      return null
    case 'not_allowed':
      return <Panel>{NOT_ALLOWED_TEXT}</Panel>
    case 'locked':
      // What the lock is, and why, is said with the status; here, only how to end it.
      return (
        <section aria-label="Actions" className="relative">
          <LineOver line={line} />
          <Button variant="outline" className="min-h-12 w-full" disabled={sending} onClick={() => onLock({ change: 'unlock' })}>
            <LockOpen aria-hidden />
            Unlock
          </Button>
        </section>
      )
    case 'buttons':
      break
    default: {
      const unknown: never = actions
      throw new Error(`unknown actions: ${JSON.stringify(unknown)}`)
    }
  }

  const press = (kind: Kind) => (asksFirst(game, kind) ? setAsking(kind) : onPress(kind))
  const buttons: { kind: Kind; label: string; icon: ReactNode }[] = [
    { kind: 'turn_on', label: 'On', icon: <Power aria-hidden /> },
    { kind: 'turn_off', label: 'Off', icon: <PowerOff aria-hidden /> },
    { kind: 'reboot', label: 'Reboot', icon: <RotateCcw aria-hidden /> },
  ]
  return (
    // Relative: what the command is doing sits over the space above the
    // buttons, so its coming and going moves nothing else on the page.
    <section aria-label="Actions" className="relative">
      <LineOver line={line} />
      <div className="grid grid-cols-4 gap-1.5">
        {buttons.map(({ kind, label, icon }) => (
          <Button
            key={kind}
            variant="outline"
            className={FOUR_ACROSS}
            disabled={sending || !actions.enabled[kind]}
            onClick={() => press(kind)}
          >
            {icon}
            {label}
          </Button>
        ))}
        <Button
          variant="outline"
          className={FOUR_ACROSS}
          disabled={sending || actions.lockAs === null}
          onClick={() => setAskingLock(actions.lockAs)}
        >
          <Lock aria-hidden />
          Lock
        </Button>
      </div>
      <AlertDialog open={stillAsking !== null} onOpenChange={(open) => !open && setAsking(null)}>
        {stillAsking && <AskFirst game={game} kind={stillAsking} onConfirm={() => onPress(stillAsking)} />}
      </AlertDialog>
      <AlertDialog open={stillAskingLock !== null} onOpenChange={(open) => !open && setAskingLock(null)}>
        {stillAskingLock && (
          <AskLock
            name={game.name}
            mode={stillAskingLock}
            onConfirm={(message) => onLock({ change: 'lock', mode: stillAskingLock, message })}
          />
        )}
      </AlertDialog>
    </section>
  )
}

function AskFirst({
  game,
  kind,
  onConfirm,
}: {
  game: Game
  kind: Exclude<Kind, 'turn_on'>
  onConfirm: () => void
}) {
  const { question, confirm } = askFirstText(kind)
  return (
    <AlertDialogContent>
      <AlertDialogTitle>{game.name} is being played</AlertDialogTitle>
      <AlertDialogDescription>{question}</AlertDialogDescription>
      <AlertDialogFooter>
        <AlertDialogCancel>Cancel</AlertDialogCancel>
        <AlertDialogAction onClick={onConfirm}>{confirm}</AlertDialogAction>
      </AlertDialogFooter>
    </AlertDialogContent>
  )
}

// Four across a 390 px phone: "Reboot" and its icon need all of a quarter.
const FOUR_ACROSS = 'min-h-12 gap-1 px-1 [&_svg:not([class*=size-])]:size-4'

/**
 * What the command (or a lock) is doing, over the space above the buttons.
 * Always there, so a screen reader announces each change. Flush right, and
 * grows upward over the name when a reason runs long.
 */
export function LineOver({ line }: { line: Line | null }) {
  return (
    <output
      className={cn(
        'absolute right-0 bottom-full mb-1 block max-w-full bg-background pl-2 text-right',
        line?.tone === 'problem' && 'font-medium text-destructive',
        line?.tone === 'done' && 'font-medium',
      )}
    >
      {line ? line.text : null}
    </output>
  )
}

/** Lock's question: which way it pins the game, and a message for everyone. */
function AskLock({ name, mode, onConfirm }: { name: string; mode: 'on' | 'off'; onConfirm: (message: string) => void }) {
  const [message, setMessage] = useState('')
  const hint = useId()
  const { title, explain, confirm } = lockQuestion(name, mode)
  return (
    <AlertDialogContent>
      <AlertDialogTitle>{title}</AlertDialogTitle>
      <AlertDialogDescription>{explain}</AlertDialogDescription>
      <label className="grid gap-1">
        <span className="font-medium">Message (optional)</span>
        <textarea
          value={message}
          onChange={(event) => setMessage(event.target.value)}
          maxLength={MAX_LOCK_MESSAGE}
          rows={3}
          aria-describedby={hint}
          className="rounded-md border border-input bg-background px-3 py-2 text-base focus-visible:outline-2 focus-visible:outline-ring"
        />
      </label>
      <p id={hint} className="-mt-2 text-sm text-muted-foreground">
        Everyone who opens this game sees it, signed in or not. {message.length} of {MAX_LOCK_MESSAGE}
      </p>
      <AlertDialogFooter>
        <AlertDialogCancel>Cancel</AlertDialogCancel>
        <AlertDialogAction onClick={() => onConfirm(message)}>{confirm}</AlertDialogAction>
      </AlertDialogFooter>
    </AlertDialogContent>
  )
}

/** A note in place of the buttons. */
export function Panel({ children }: { children: ReactNode }) {
  return (
    <section aria-label="Actions" className="font-medium">
      <p>{children}</p>
    </section>
  )
}
