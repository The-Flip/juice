import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Lock, Power, PowerOff, RotateCcw } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import type { Machine } from '@/api/schema'
import { ApiError } from '@/api/client'
import { pressKey, sendCommand, useLatestPress } from '@/api/commands'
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
  lockText,
  machineActions,
  pressNotice,
  shownLine,
  type Kind,
  type Line,
  type MachineActions as Actions,
} from '@/domain/commands'
import { useFloor, useHeardCommand } from '@/floor/store'
import { useNow } from '@/lib/useNow'
import { cn } from '@/lib/utils'

/**
 * On, Off and Reboot for one machine, and what its command is doing (IA §4
 * "Machine" item 2). `readAt` is when `machine` was read, to tell what the
 * read says from what the stream has said since.
 */
export function MachineActions({ machine, readAt }: { machine: Machine; readAt: number }) {
  const session = useSession().data
  const heard = useHeardCommand(machine.asset_id)
  const command = currentCommand(machine, readAt, heard)
  const me = session?.kind === 'signed_in' ? session.actor : null
  // The press is kept per machine, not here: a sheet switched to another
  // game mid-press, and back, finds it still sending or answered.
  const press = useLatestPress(machine.asset_id)
  const sending = isSending(press)
  const now = useNow(10_000)
  const queryClient = useQueryClient()
  const send = useMutation({
    mutationKey: pressKey(machine.asset_id),
    // Sent now or refused now, never held: by default a press made while the
    // browser thinks it's offline waits, and goes out whenever the network is
    // back, switching a game minutes after anyone asked.
    networkMode: 'always',
    mutationFn: (kind: Kind) => sendCommand(machine.asset_id, kind),
    onMutate: () => useFloor.getState().dismissCommand(machine.asset_id),
    onSuccess: (answer) => {
      if (answer.kind === 'accepted') useFloor.getState().takeAccepted(machine.asset_id, answer.accepted, me)
    },
    onError: (error) => {
      // Ask who is looking again, so an ended session gets its banner.
      if (error instanceof ApiError && error.status === 401) void queryClient.invalidateQueries({ queryKey: ['me'] })
    },
  })

  if (!session) return null
  const actions = machineActions(machine, command, session)
  return (
    <ActionsPanel
      machine={machine}
      actions={actions}
      line={shownLine(pressNotice(press, now), command, me, sending)}
      sending={sending}
      onPress={(kind) => send.mutate(kind)}
    />
  )
}

/** What MachineActions shows, given everything it decided. Also drawn by /_states. */
export function ActionsPanel({
  machine,
  actions,
  line,
  sending,
  onPress,
}: {
  machine: Machine
  actions: Actions
  line: Line | null
  sending: boolean
  onPress: (kind: Kind) => void
}) {
  const [asking, setAsking] = useState<Exclude<Kind, 'turn_on'> | null>(null)
  switch (actions.kind) {
    case 'hidden':
      return null
    case 'not_allowed':
      return <Panel>Your account can’t switch machines.</Panel>
    case 'locked':
      return (
        <Panel>
          <span className="inline-flex items-center gap-1">
            <Lock aria-hidden className="size-4" />
            {lockText(actions.mode)}
          </span>
        </Panel>
      )
    case 'buttons':
      break
    default: {
      const unknown: never = actions
      throw new Error(`unknown actions: ${JSON.stringify(unknown)}`)
    }
  }

  const press = (kind: Kind) => (asksFirst(machine, kind) ? setAsking(kind) : onPress(kind))
  // The question goes the moment its answer could no longer be sent: someone
  // else's command greyed the buttons while it was open.
  const stillAsking = asking !== null && !sending && actions.enabled[asking] ? asking : null
  const buttons: { kind: Kind; label: string; icon: ReactNode }[] = [
    { kind: 'turn_on', label: 'On', icon: <Power aria-hidden /> },
    { kind: 'turn_off', label: 'Off', icon: <PowerOff aria-hidden /> },
    { kind: 'reboot', label: 'Reboot', icon: <RotateCcw aria-hidden /> },
  ]
  return (
    // Relative: what the command is doing sits over the space above the
    // buttons, so its coming and going moves nothing else on the page.
    <section aria-label="Actions" className="relative">
      {/* Always there, so a screen reader announces each change. Flush right,
          and grows upward over the name when a reason runs long. */}
      <output
        className={cn(
          'absolute right-0 bottom-full mb-1 block max-w-full bg-background pl-2 text-right',
          line?.tone === 'problem' && 'font-medium text-destructive',
          line?.tone === 'done' && 'font-medium',
        )}
      >
        {line ? line.text : null}
      </output>
      <div className="grid grid-cols-3 gap-2">
        {buttons.map(({ kind, label, icon }) => (
          <Button
            key={kind}
            variant="outline"
            className="min-h-12"
            disabled={sending || !actions.enabled[kind]}
            onClick={() => press(kind)}
          >
            {icon}
            {label}
          </Button>
        ))}
      </div>
      <AlertDialog open={stillAsking !== null} onOpenChange={(open) => !open && setAsking(null)}>
        {stillAsking && <AskFirst machine={machine} kind={stillAsking} onConfirm={() => onPress(stillAsking)} />}
      </AlertDialog>
    </section>
  )
}

function AskFirst({
  machine,
  kind,
  onConfirm,
}: {
  machine: Machine
  kind: Exclude<Kind, 'turn_on'>
  onConfirm: () => void
}) {
  const { question, confirm } = askFirstText(kind)
  return (
    <AlertDialogContent>
      <AlertDialogTitle>{machine.name} is being played</AlertDialogTitle>
      <AlertDialogDescription>{question}</AlertDialogDescription>
      <AlertDialogFooter>
        <AlertDialogCancel>Cancel</AlertDialogCancel>
        <AlertDialogAction onClick={onConfirm}>{confirm}</AlertDialogAction>
      </AlertDialogFooter>
    </AlertDialogContent>
  )
}

function Panel({ children }: { children: ReactNode }) {
  return (
    <section aria-label="Actions" className="font-medium">
      <p>{children}</p>
    </section>
  )
}
