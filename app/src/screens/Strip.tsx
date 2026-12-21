import { useMemo, useState, type FormEvent, type ReactNode } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { ChevronLeft } from 'lucide-react'
import { Link, useParams } from 'react-router'
import { requestProblem } from '@/api/client'
import { useFloorMap } from '@/api/floorMap'
import { useGames } from '@/api/games'
import { useSession } from '@/api/me'
import { useSendChange } from '@/api/relabels'
import { renameStrip, takeStrip, useStrips } from '@/api/strips'
import { GameSheetGame } from '@/components/GameSheet'
import { LoadError } from '@/components/LoadError'
import { OutletActions } from '@/components/OutletActions'
import { ChangeSent, ConfirmChange, MoveList, NameOutlet, OutletLabel, PutList, RelabelLine, type SheetStep } from '@/components/OutletChanges'
import { LazyStripPowerGraph } from '@/components/LazyPowerGraph'
import type { StripMoment } from '@/components/PowerGraph'
import { OutletContents, OutletRow, StripsNotShown } from '@/components/StripParts'
import { StripsMap } from '@/components/StripsMap'
import { Button } from '@/components/ui/button'
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet'
import { describeLoadError } from '@/api/client'
import { gamePath } from '@/domain/games'
import { changeAbout, openOutletsByStrip, relabelRefusalText } from '@/domain/relabels'
import {
  isPlug,
  outletColour,
  stripDrawText,
  stripName,
  stripPlace,
  stripStatusText,
  whyNotRenamed,
  type Strip as StripData,
} from '@/domain/strips'
import { dismissSeenRelabel } from '@/floor/store'
import { useNow } from '@/lib/useNow'

/**
 * A strip (`/outlets/:deviceId`), for anyone signed in: whether juice can reach
 * it, what the Kasa app calls it, its outlets in order with what is on each,
 * and where it is on the floor map. An outlet opens a sheet: the game on it,
 * with the game's own buttons, or what the outlet is when it has none.
 */
export function Strip() {
  const { deviceId = '' } = useParams()
  const session = useSession()
  return (
    <main className="mx-auto w-full max-w-2xl px-4 pt-1 pb-6">
      <Link to="/outlets" className="-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground">
        <ChevronLeft aria-hidden className="size-5" />
        Outlets
      </Link>
      {session.data?.kind === 'signed_in' ? (
        <Body deviceId={deviceId} canRename={session.data.canControlPower} />
      ) : (
        <>
          <h1 className="mb-3 text-2xl font-semibold">Strip</h1>
          <StripsNotShown session={session.data} />
        </>
      )}
    </main>
  )
}

/** The strip, found in the one read of them all (the list reads the same), so the page and the list never disagree. */
function Body({ deviceId, canRename }: { deviceId: string; canRename: boolean }) {
  const strips = useStrips()
  if (!strips.data) {
    if (strips.isError) return <LoadError error={strips.error} retrying={strips.isFetching} />
    return <p className="mt-2 text-muted-foreground">Loading…</p>
  }
  const strip = strips.data.strips.find((each) => each.device_id === deviceId)
  if (!strip) {
    return (
      <>
        <h1 className="text-2xl font-semibold">No such strip</h1>
        <p className="mt-2 text-muted-foreground">juice has no strip by that address. Outlets lists every one.</p>
      </>
    )
  }
  // Said again in an open outlet's sheet, which covers it: that outlet's status is as last read.
  const readError = strips.isError ? <LoadError error={strips.error} retrying={strips.isFetching} /> : null
  return (
    <>
      {readError}
      {/* Keyed: a sheet or a rename left open on one strip never carries over to the next. */}
      <Details key={strip.device_id} strip={strip} strips={strips.data.strips} canRename={canRename} readError={readError} />
    </>
  )
}

function Details({
  strip,
  strips,
  canRename,
  readError,
}: {
  strip: StripData
  strips: readonly StripData[]
  canRename: boolean
  readError: ReactNode
}) {
  const now = useNow()
  const games = useGames()
  const map = useFloorMap()
  const [open, setOpen] = useState<number | null>(null)
  const [step, setStep] = useState<SheetStep>({ kind: 'outlet' })
  const [renaming, setRenaming] = useState(false)
  // What the graph shows for each outlet when it isn't now; null while live.
  const [moment, setMoment] = useState<StripMoment>(null)
  const onGraph = useMemo(() => new Map(strip.outlets.map((each) => [each.plug_id, each.machine?.asset_id ?? null])), [strip.outlets])
  const outlet = strip.outlets.find((each) => each.plug_id === open) ?? null
  const plug = isPlug(strip)
  // Only while the sheet still asks that question: one closed or moved on mid-send stays as it is.
  const sender = useSendChange((relabel, change) =>
    setStep((now) => (now.kind === 'confirm' && now.change === change ? { kind: 'sent', relabelId: relabel?.relabel_id ?? null, ...changeAbout(change, strips) } : now)),
  )
  const openOutlets = openOutletsByStrip(strips, map.data?.places ?? []).reduce((sum, each) => sum + each.outlets.length, 0)
  const toStep = (next: SheetStep) => {
    sender.reset()
    setStep(next)
  }
  const openSheet = (plugId: number) => {
    toStep({ kind: 'outlet' })
    setOpen(plugId)
  }
  const closeSheet = () => {
    // How a change sent from the sheet ended has been seen there.
    if (step.kind === 'sent') dismissSeenRelabel(step.relabelId)
    setOpen(null)
  }
  return (
    <>
      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
        <h1 className="text-2xl font-semibold break-words">{stripName(strip)}</h1>
        {canRename && !plug && (
          <Button variant="outline" onClick={() => setRenaming(true)}>
            Rename
          </Button>
        )}
      </div>
      <dl className="mt-3 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1">
        <dt className="text-muted-foreground">Status</dt>
        <dd>{stripStatusText(strip, now)}</dd>
        <dt className="text-muted-foreground">Draw</dt>
        <dd className="tabular-nums">{stripDrawText(strip)}</dd>
        {!plug && (
          <>
            <dt className="text-muted-foreground">In the Kasa app</dt>
            <dd className="break-words">{strip.kasa_name ?? 'Not reported yet'}</dd>
          </>
        )}
      </dl>

      <div className="mt-4">
        <RelabelLine strips={strips} />
      </div>
      {/* A plug with no meter has nothing to draw. */}
      {strip.outlets.some((each) => each.has_emeter) && (
        <div className="mb-4">
          <LazyStripPowerGraph deviceId={strip.device_id} name={stripName(strip)} outlets={onGraph} onMoment={setMoment} />
        </div>
      )}
      <ul aria-label="Outlets" className="divide-y rounded-md border">
        {strip.outlets.map((each) => (
          <li key={each.plug_id}>
            <OutletRow
              outlet={each}
              onOpen={() => openSheet(each.plug_id)}
              graph={{ colour: outletColour(each.outlet), then: moment === null ? undefined : { watts: moment.values.get(each.plug_id) ?? null, shown: moment.shown } }}
            />
          </li>
        ))}
      </ul>

      <h2 className="mt-6 mb-2 text-lg font-semibold">Where it is</h2>
      {/* A failed read says so, with the map as last read under it, if there is one. */}
      {map.isError && <LoadError error={map.error} retrying={map.isFetching} />}
      {map.data ? (
        stripPlace(strip, map.data.places) !== null ? (
          <>
            {/* Out to the screen's edges on a phone, as on the hub: the names need every pixel. */}
            <div className="-mx-4 md:mx-0">
              <StripsMap layout={map.data} strips={strips} focus={strip} />
            </div>
            <p className="mt-2 text-sm text-muted-foreground">Its games are dark, numbered by outlet. Tap another game to go to its strip.</p>
          </>
        ) : (
          <p className="text-muted-foreground">None of its games is on the floor map.</p>
        )
      ) : map.isError ? null : (
        <p className="text-muted-foreground">Loading the floor map…</p>
      )}

      <Sheet open={outlet !== null} onOpenChange={(isOpen) => isOpen || closeSheet()}>
        {outlet && (
          <SheetContent className={step.kind === 'outlet' ? undefined : 'max-h-[85svh]'}>
            {(() => {
              const back = () => toStep({ kind: 'outlet' })
              switch (step.kind) {
                case 'outlet':
                  return (
                    <>
                      {outlet.machine ? (
                        <OutletGame machine={outlet.machine} games={games} />
                      ) : (
                        <>
                          {readError && (
                            <div>
                              {readError}
                              <p className="px-4 pt-2 text-sm">This outlet’s status is as juice last read it, and may be out of date.</p>
                            </div>
                          )}
                          <OutletContents outlet={outlet} />
                          <OutletActions outlet={outlet} />
                        </>
                      )}
                      <OutletLabel outlet={outlet} strip={strip} openOutlets={openOutlets} onStep={toStep} />
                    </>
                  )
                case 'move':
                  return (
                    <MoveList
                      step={step}
                      strips={strips}
                      map={map.data}
                      onBack={back}
                      onChoose={(plugId) => toStep({ kind: 'confirm', change: { kind: 'put', plugId, assetId: step.assetId, name: step.name } })}
                    />
                  )
                case 'put':
                  return (
                    <PutList
                      outlet={outlet}
                      strips={strips}
                      map={map.data}
                      mapError={map.isError ? describeLoadError(map.error) : null}
                      onBack={back}
                      onChoose={(game) =>
                        toStep({ kind: 'confirm', change: { kind: 'put', plugId: outlet.plug_id, assetId: game.asset_id, name: game.name } })
                      }
                    />
                  )
                case 'name':
                  return (
                    <NameOutlet
                      outlet={outlet}
                      strips={strips}
                      typed={step.label}
                      onBack={back}
                      onNext={(label) => toStep({ kind: 'confirm', change: { kind: 'label', plugId: outlet.plug_id, label } })}
                    />
                  )
                case 'confirm':
                  return (
                    <ConfirmChange
                      change={step.change}
                      strips={strips}
                      sending={sender.sending}
                      refusal={sender.error ? relabelRefusalText(sender.error, 'sending', strips) : null}
                      // A name comes back to its field, as typed; anything else, to the outlet.
                      onBack={() => (step.change.kind === 'label' ? toStep({ kind: 'name', label: step.change.label }) : back())}
                      onSend={(offMap) => sender.send(step.change, offMap)}
                    />
                  )
                case 'sent':
                  return <ChangeSent relabelId={step.relabelId} assetId={step.assetId} title={step.title} strips={strips} onClose={closeSheet} />
                default: {
                  const unknown: never = step
                  throw new Error(`unknown sheet step: ${JSON.stringify(unknown)}`)
                }
              }
            })()}
          </SheetContent>
        )}
      </Sheet>
      <Sheet open={renaming} onOpenChange={setRenaming}>
        {renaming && (
          <SheetContent>
            <Rename strip={strip} onDone={() => setRenaming(false)} />
          </SheetContent>
        )}
      </Sheet>
    </>
  )
}

/**
 * The game on an outlet, in its sheet: the hub's sheet for it, with the game's
 * own buttons, once the games are read. Until then, or if they can't be, its
 * name and why there is no more: never "no game", which the row just said there is.
 */
function OutletGame({ machine, games }: { machine: { asset_id: string; name: string }; games: ReturnType<typeof useGames> }) {
  const game = games.data?.find((each) => each.asset_id === machine.asset_id)
  if (game) return <GameSheetGame game={game} readAt={games.dataUpdatedAt} />
  return (
    <>
      <SheetTitle>
        <Link to={gamePath(machine.asset_id)} className="underline underline-offset-4">
          {machine.name}
        </Link>
      </SheetTitle>
      <SheetDescription asChild>
        <div>{games.isError ? <LoadError error={games.error} retrying={games.isFetching} /> : <p className="text-muted-foreground">Loading…</p>}</div>
      </SheetDescription>
    </>
  )
}

/** juice's name for the strip. The Kasa app keeps its own. */
function Rename({ strip, onDone }: { strip: StripData; onDone: () => void }) {
  const queryClient = useQueryClient()
  const [name, setName] = useState(strip.named && strip.name !== strip.kasa_name ? strip.name : '')
  const rename = useMutation({
    mutationFn: (to: string) => renameStrip(strip.device_id, to),
    networkMode: 'always',
    onSuccess: (renamed: StripData) => {
      takeStrip(queryClient, renamed)
      onDone()
    },
    onError: (error: unknown) => {
      if (requestProblem(error).kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
    },
  })
  const submit = (event: FormEvent) => {
    event.preventDefault()
    rename.mutate(name)
  }
  return (
    <form onSubmit={submit} className="flex flex-col gap-3">
      <SheetTitle>Rename {stripName(strip)}</SheetTitle>
      <SheetDescription>
        {strip.kasa_name
          ? `What staff call it. In the Kasa app it stays “${strip.kasa_name}”; leave this empty to call it that here too.`
          : 'What staff call it. Leave it empty to call it what the Kasa app does.'}
      </SheetDescription>
      <label className="flex flex-col gap-1">
        <span className="font-medium">Name</span>
        <input
          value={name}
          onChange={(event) => setName(event.target.value)}
          maxLength={100}
          autoComplete="off"
          className="min-h-11 rounded-md border border-input bg-background px-3 text-base"
        />
      </label>
      {rename.isError && (
        <p role="alert" className="font-medium">
          {whyNotRenamed(rename.error)}
        </p>
      )}
      <div className="flex justify-end gap-2">
        <Button type="button" variant="outline" onClick={onDone}>
          Cancel
        </Button>
        <Button type="submit" disabled={rename.isPending}>
          {rename.isPending ? 'Saving…' : 'Save'}
        </Button>
      </div>
    </form>
  )
}
