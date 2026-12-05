import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Power, PowerOff } from 'lucide-react'
import type { ReactNode } from 'react'
import { requestProblem } from '@/api/client'
import { outletPressKey, sendOutletCommand, useLatestPress, type OutletKind } from '@/api/commands'
import { useSession } from '@/api/me'
import { STRIPS_KEY } from '@/api/strips'
import { LineOver, Panel } from '@/components/GameActions'
import { Button } from '@/components/ui/button'
import {
  heardCommand,
  isSending,
  notAllowedText,
  outletActions,
  outletKey,
  pressNotice,
  shownLine,
  type Line,
  type OutletActions as Actions,
} from '@/domain/commands'
import type { Outlet } from '@/domain/strips'
import { useFloor, useHeardCommand } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/**
 * On and Off for an outlet with no game (docs/app-v2/outlet_assignment.md,
 * step 4), and what its command is doing: a game's buttons, without Reboot
 * or Lock. Its status comes from the strips' read, which is read again when
 * the command ends (src/floor/useFloorStream.ts).
 */
export function OutletActions({ outlet }: { outlet: Outlet }) {
  const session = useSession().data
  const key = outletKey(outlet.plug_id)
  const command = heardCommand(useHeardCommand(key))
  const me = session?.kind === 'signed_in' ? session.actor : null
  // Kept per outlet, as a game's are per game: a sheet closed mid-press and
  // opened again finds it still sending or answered.
  const press = useLatestPress(outletPressKey(outlet.plug_id))
  const sending = isSending(press)
  const now = useNow(10_000)
  const queryClient = useQueryClient()
  const send = useMutation({
    mutationKey: outletPressKey(outlet.plug_id),
    // Sent now or refused now, never held, as a game's press is.
    networkMode: 'always',
    mutationFn: (kind: OutletKind) => sendOutletCommand(outlet.plug_id, kind),
    onMutate: () => useFloor.getState().dismissCommand(key),
    onSuccess: (answer) => {
      if (answer.kind === 'accepted') useFloor.getState().takeAccepted(key, answer.accepted, me)
      // Already that way: the read said otherwise, and no command will end to read it again.
      else void queryClient.invalidateQueries({ queryKey: STRIPS_KEY })
    },
    // Ask who is looking again, so an ended session gets its banner.
    onError: (error: unknown) => {
      if (requestProblem(error).kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
    },
  })

  if (!session) return null
  return (
    <OutletPanel
      actions={outletActions(outlet, command, session)}
      line={shownLine(pressNotice(press, now, 'outlets'), command, me, sending)}
      sending={sending}
      onPress={(kind) => send.mutate(kind)}
    />
  )
}

/** What OutletActions shows, given everything it decided. Also drawn by /_states. */
export function OutletPanel({
  actions,
  line,
  sending,
  onPress,
}: {
  actions: Actions
  line: Line | null
  sending: boolean
  onPress: (kind: OutletKind) => void
}) {
  switch (actions.kind) {
    case 'hidden':
      return null
    case 'not_allowed':
      return <Panel>{notAllowedText('outlets')}</Panel>
    case 'buttons':
      break
    default: {
      const unknown: never = actions
      throw new Error(`unknown actions: ${JSON.stringify(unknown)}`)
    }
  }
  const buttons: { kind: OutletKind; label: string; icon: ReactNode }[] = [
    { kind: 'turn_on', label: 'On', icon: <Power aria-hidden /> },
    { kind: 'turn_off', label: 'Off', icon: <PowerOff aria-hidden /> },
  ]
  return (
    // Room above for the command's line, which sits over it as on a game's sheet.
    <section aria-label="Actions" className="relative mt-8">
      <LineOver line={line} />
      <div className="grid grid-cols-2 gap-1.5">
        {buttons.map(({ kind, label, icon }) => (
          <Button key={kind} variant="outline" className="min-h-12" disabled={sending || !actions.enabled[kind]} onClick={() => onPress(kind)}>
            {icon}
            {label}
          </Button>
        ))}
      </div>
    </section>
  )
}
