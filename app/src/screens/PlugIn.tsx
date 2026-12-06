import { useState } from 'react'
import { ChevronLeft } from 'lucide-react'
import { Link, useLocation, useNavigate, useParams } from 'react-router'
import { useFloorMap } from '@/api/floorMap'
import { useSession } from '@/api/me'
import { useSendChange } from '@/api/relabels'
import { useStrips } from '@/api/strips'
import { LoadError } from '@/components/LoadError'
import { ChangeSent, ConfirmChange, OpenOutlets, RelabelLine } from '@/components/OutletChanges'
import { StripsNotShown } from '@/components/StripParts'
import { Sheet, SheetContent } from '@/components/ui/sheet'
import { gameOutlet, openOutletsNearest } from '@/domain/looseEnds'
import { NOT_ALLOWED_TO_CHANGE, outletWhere, relabelRefusalText, type Change } from '@/domain/relabels'
import type { Strip } from '@/domain/strips'
import { stripPath } from '@/domain/strips'
import type { FloorMap } from '@/api/schema'
import { dismissSeenRelabel } from '@/floor/store'

/**
 * Plug in (`/outlets/plug-in/:assetId`), for someone who can change outlets:
 * a game on no outlet, and the open outlets to put it on, the strips whose
 * games stand nearest it first (docs/app-v2/outlet_assignment.md, step 9).
 * Opened from the editor after a save, a game's sheet on the hub's map, and
 * Outlets' loose ends; Back returns there.
 */
export function PlugIn() {
  const { assetId = '' } = useParams()
  const session = useSession()
  return (
    <main className="mx-auto w-full max-w-2xl px-4 pt-1 pb-6">
      <BackLink />
      {session.data?.kind === 'signed_in' ? (
        session.data.canControlPower ? (
          <Body assetId={assetId} />
        ) : (
          <>
            <h1 className="mb-3 text-2xl font-semibold">Plug in</h1>
            <p>{NOT_ALLOWED_TO_CHANGE}</p>
          </>
        )
      ) : (
        <>
          <h1 className="mb-3 text-2xl font-semibold">Plug in</h1>
          <StripsNotShown session={session.data} />
        </>
      )}
    </main>
  )
}

/** Back where it was opened from; to Outlets when it was opened by its address. */
function BackLink() {
  const navigate = useNavigate()
  const opened = useLocation().key !== 'default'
  const className = '-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground'
  return opened ? (
    <button type="button" className={className} onClick={() => void navigate(-1)}>
      <ChevronLeft aria-hidden className="size-5" />
      Back
    </button>
  ) : (
    <Link to="/outlets" className={className}>
      <ChevronLeft aria-hidden className="size-5" />
      Outlets
    </Link>
  )
}

function Body({ assetId }: { assetId: string }) {
  const strips = useStrips()
  const map = useFloorMap()
  if (!strips.data || !map.data) {
    const failed = strips.isError ? strips : map.isError ? map : null
    if (failed) return <LoadError error={failed.error} retrying={failed.isFetching} />
    return <p className="mt-2 text-muted-foreground">Loading…</p>
  }
  const game = [...map.data.places, ...map.data.unplaced].find((each) => each.asset_id === assetId)
  if (!game) {
    return (
      <>
        <h1 className="text-2xl font-semibold">No such game</h1>
        <p className="mt-2 text-muted-foreground">FlipFix has no game {assetId}.</p>
      </>
    )
  }
  return (
    <>
      {strips.isError && <LoadError error={strips.error} retrying={strips.isFetching} />}
      <Choose game={{ assetId, name: game.name ?? assetId }} strips={strips.data.strips} map={map.data} />
    </>
  )
}

type Step = { kind: 'list' } | { kind: 'confirm'; change: Change } | { kind: 'sent'; relabelId: string | null }

function Choose({ game, strips, map }: { game: { assetId: string; name: string }; strips: readonly Strip[]; map: FloorMap }) {
  const [step, setStep] = useState<Step>({ kind: 'list' })
  // Only while the sheet still asks that question: one closed mid-send stays as it is.
  const sender = useSendChange((relabel, change) =>
    setStep((now) => (now.kind === 'confirm' && now.change === change ? { kind: 'sent', relabelId: relabel?.relabel_id ?? null } : now)),
  )
  const toStep = (next: Step) => {
    sender.reset()
    setStep(next)
  }
  const close = () => {
    if (step.kind === 'sent') dismissSeenRelabel(step.relabelId)
    toStep({ kind: 'list' })
  }
  const on = gameOutlet(strips, game.assetId)
  const onMap = map.places.some((place) => place.asset_id === game.assetId)
  return (
    <>
      <h1 className="text-2xl font-semibold break-words">Plug in {game.name}</h1>
      <div className="mt-3">
        <RelabelLine strips={strips} />
      </div>
      {on ? (
        <p className="mt-2">
          {game.name} is on{' '}
          <Link to={stripPath(on.strip.device_id)} className="inline-flex min-h-11 items-center underline underline-offset-4">
            {outletWhere(strips, on.outlet.plug_id)}
          </Link>
          .
        </p>
      ) : (
        <>
          <p className="mt-2 mb-4 text-muted-foreground">
            {onMap ? 'Strips whose games stand nearest it come first.' : 'It isn’t on the floor map, so the strips are in floor order.'}
          </p>
          <OpenOutlets
            groups={openOutletsNearest(strips, map.places, game.assetId)}
            onChoose={(plugId) => toStep({ kind: 'confirm', change: { kind: 'put', plugId, assetId: game.assetId, name: game.name } })}
          />
        </>
      )}

      <Sheet open={step.kind !== 'list'} onOpenChange={(open) => open || close()}>
        {step.kind !== 'list' && (
          <SheetContent className="max-h-[85svh]">
            {step.kind === 'confirm' ? (
              <ConfirmChange
                change={step.change}
                strips={strips}
                sending={sender.sending}
                refusal={sender.error ? relabelRefusalText(sender.error, 'sending', strips) : null}
                onBack={close}
                onSend={(offMap) => sender.send(step.change, offMap)}
              />
            ) : (
              <ChangeSent relabelId={step.relabelId} assetId={game.assetId} title={game.name} strips={strips} onClose={close} />
            )}
          </SheetContent>
        )}
      </Sheet>
    </>
  )
}
