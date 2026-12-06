import { useEffect, useId, useState, type FormEvent } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { ChevronLeft } from 'lucide-react'
import { Link } from 'react-router'
import type { FloorMap, LabelWrite, LabelWritePlan, RelabelPlan } from '@/api/schema'
import { requestProblem } from '@/api/client'
import { useSession } from '@/api/me'
import { relabelPreviewQuery } from '@/api/relabels'
import { Button } from '@/components/ui/button'
import { SheetDescription, SheetTitle } from '@/components/ui/sheet'
import {
  changeWarnings,
  changeWords,
  gamesToPut,
  labelActions,
  mapLineText,
  nameToStartFrom,
  NOT_ALLOWED_TO_CHANGE,
  openOutletsByStrip,
  outletWhere,
  relabelHeadline,
  relabelRefusalText,
  writePhaseText,
  type Change,
  type GameChoice,
  type HeardRelabel,
  type LabelActions,
  type MapLine,
} from '@/domain/relabels'
import { openOutletText, outletTitle, type Outlet, type Strip } from '@/domain/strips'
import { gamePath } from '@/domain/games'
import { useFloor, useHeardRelabel, useRelabelMapLine } from '@/floor/store'
import { cn } from '@/lib/utils'

/**
 * What the outlet sheet shows, step by step: the outlet itself; where to
 * move its game; which game to put on it; the labels a change would write;
 * and how the writes went.
 */
export type SheetStep =
  | { kind: 'outlet' }
  | { kind: 'move'; assetId: string; name: string }
  | { kind: 'put' }
  /** `label`: what was typed, when coming back from its question. */
  | { kind: 'name'; label?: string }
  | { kind: 'confirm'; change: Change }
  /** `title` is the game, or the outlet a naming is of (`assetId` null). */
  | { kind: 'sent'; relabelId: string | null; assetId: string | null; title: string }

/**
 * "This outlet", in its sheet: its Kasa label, and what can be done with it.
 * An outlet with a game: Move to another outlet, Take off the floor. One
 * without: Put a game on this outlet, Name this outlet.
 */
export function OutletLabel({
  outlet,
  strip,
  openOutlets,
  onStep,
}: {
  outlet: Outlet
  strip: Strip
  /** How many outlets a game could be moved to. */
  openOutlets: number
  onStep: (step: SheetStep) => void
}) {
  const session = useSession().data
  if (!session) return null
  return <OutletLabelPanel outlet={outlet} actions={labelActions(session, strip)} openOutlets={openOutlets} onStep={onStep} />
}

/** What OutletLabel shows, given what may be done. Also drawn by /_states. */
export function OutletLabelPanel({
  outlet,
  actions,
  openOutlets,
  onStep,
}: {
  outlet: Outlet
  actions: LabelActions
  openOutlets: number
  onStep: (step: SheetStep) => void
}) {
  const heading = useId()
  if (actions.kind === 'hidden') return null
  const game = outlet.machine
  const blocked = actions.kind === 'buttons' ? actions.blocked : null
  return (
    <section aria-labelledby={heading} className="mt-6 space-y-2">
      <h3 id={heading} className="font-semibold">
        This outlet
      </h3>
      <p className="text-muted-foreground">
        Kasa label: <span className="font-mono break-words text-foreground">{outlet.alias.trim() || '(none)'}</span>
      </p>
      {(() => {
        switch (actions.kind) {
          case 'not_allowed':
            return <p className="font-medium">{NOT_ALLOWED_TO_CHANGE}</p>
          case 'buttons':
            return (
              <>
                {blocked && <p className="font-medium">{blocked}</p>}
                {game ? (
                  <div className="grid gap-1.5">
                    <Button
                      variant="outline"
                      className="min-h-12 justify-between"
                      disabled={blocked !== null}
                      onClick={() => onStep({ kind: 'move', assetId: game.asset_id, name: game.name })}
                    >
                      Move to another outlet
                      <span className="font-normal text-muted-foreground">{openOutlets} open</span>
                    </Button>
                    <Button
                      variant="outline"
                      className="min-h-12 justify-between"
                      disabled={blocked !== null}
                      onClick={() => onStep({ kind: 'confirm', change: { kind: 'free', plugId: outlet.plug_id, assetId: game.asset_id, name: game.name } })}
                    >
                      Take off the floor
                      <span className="font-normal text-muted-foreground">frees this outlet</span>
                    </Button>
                  </div>
                ) : (
                  <div className="grid gap-1.5">
                    <Button variant="outline" className="min-h-12" disabled={blocked !== null} onClick={() => onStep({ kind: 'put' })}>
                      Put a game on this outlet
                    </Button>
                    <Button variant="outline" className="min-h-12" disabled={blocked !== null} onClick={() => onStep({ kind: 'name' })}>
                      Name this outlet
                    </Button>
                  </div>
                )}
              </>
            )
          default: {
            const unknown: never = actions
            throw new Error(`unknown label actions: ${JSON.stringify(unknown)}`)
          }
        }
      })()}
    </section>
  )
}

function Back({ onBack }: { onBack: () => void }) {
  return (
    <Button type="button" variant="ghost" className="-ml-2 min-h-11 self-start px-2" onClick={onBack}>
      <ChevronLeft aria-hidden className="size-5" />
      Back
    </Button>
  )
}

/** Where to move a game: every open outlet juice can reach, strip by strip as the room has them. */
export function MoveList({
  step,
  strips,
  map,
  onBack,
  onChoose,
}: {
  step: { assetId: string; name: string }
  strips: readonly Strip[]
  map: FloorMap | undefined
  onBack: () => void
  onChoose: (plugId: number) => void
}) {
  return (
    <>
      <Back onBack={onBack} />
      <SheetTitle>Move {step.name} to…</SheetTitle>
      <SheetDescription>An outlet with no game, on a strip juice can reach.</SheetDescription>
      <OpenOutlets groups={openOutletsByStrip(strips, map?.places ?? [])} onChoose={onChoose} />
    </>
  )
}

/**
 * Open outlets to choose from, strip by strip, each strip with the game of
 * its that stands nearest, when that is known (Plug in).
 */
export function OpenOutlets({
  groups,
  onChoose,
}: {
  groups: readonly { strip: Strip; outlets: readonly Outlet[]; near?: string | null }[]
  onChoose: (plugId: number) => void
}) {
  return (
    <section aria-label="Open outlets" className="space-y-4">
      {groups.length === 0 && <p className="font-medium">No open outlet juice can reach.</p>}
      {groups.map(({ strip, outlets, near }) => (
        <fieldset key={strip.device_id}>
          <legend className="mb-1 font-semibold">
            {strip.name}
            {near && (
              <>
                {' '}
                <span className="font-normal text-muted-foreground">· near {near}</span>
              </>
            )}
          </legend>
          <ul className="divide-y rounded-md border">
            {outlets.map((outlet) => (
              <li key={outlet.plug_id}>
                <button
                  type="button"
                  onClick={() => onChoose(outlet.plug_id)}
                  className="flex min-h-12 w-full items-center gap-3 px-3 py-2 text-left hover:bg-muted focus-visible:bg-muted focus-visible:outline-none"
                >
                  <span className="shrink-0 font-medium">{outletTitle(outlet)}</span>
                  <span className="sr-only">, </span>
                  <span className="min-w-0 flex-1 truncate text-muted-foreground">{openOutletText(outlet)}</span>
                </button>
              </li>
            ))}
          </ul>
        </fieldset>
      ))}
    </section>
  )
}

/**
 * Which game to put on an open outlet: every FlipFix game, with a search.
 * Choosing one that is on an outlet moves it here, as the floor map editor's
 * empty spot does.
 */
export function PutList({
  outlet,
  strips,
  map,
  mapError,
  onBack,
  onChoose,
}: {
  outlet: Outlet
  strips: readonly Strip[]
  map: FloorMap | undefined
  mapError: string | null
  onBack: () => void
  onChoose: (game: GameChoice) => void
}) {
  const [query, setQuery] = useState('')
  const found = map ? gamesToPut(map, strips, query) : null
  return (
    <>
      <Back onBack={onBack} />
      <SheetTitle>Put a game on {outletWhere(strips, outlet.plug_id)}</SheetTitle>
      <SheetDescription>Every game FlipFix knows. Choosing one on an outlet moves it here.</SheetDescription>
      <input
        type="search"
        aria-label="Find a game"
        placeholder="Name or asset tag"
        value={query}
        onChange={(event) => setQuery(event.target.value)}
        autoComplete="off"
        className="h-12 w-full shrink-0 rounded-md border border-input bg-background px-3 text-base outline-none focus-visible:ring-2 focus-visible:ring-ring"
      />
      {!found ? (
        <p className={cn(mapError && 'font-medium')}>{mapError ?? 'Loading the games…'}</p>
      ) : found.onNoOutlet.length + found.onAnOutlet.length === 0 ? (
        <p className="font-medium">No game matches “{query.trim()}”.</p>
      ) : (
        <div className="space-y-4">
          <GameGroup label="On no outlet" games={found.onNoOutlet} onChoose={onChoose} />
          <GameGroup label="On an outlet: choosing one moves it here" games={found.onAnOutlet} onChoose={onChoose} />
        </div>
      )}
    </>
  )
}

function GameGroup({ label, games, onChoose }: { label: string; games: readonly GameChoice[]; onChoose: (game: GameChoice) => void }) {
  if (games.length === 0) return null
  return (
    <fieldset>
      <legend className="mb-1 font-semibold">{label}</legend>
      <ul className="divide-y rounded-md border">
        {games.map((game) => (
          <GameChoiceRow key={game.asset_id} game={game} onChoose={onChoose} />
        ))}
      </ul>
    </fieldset>
  )
}

/** One game to choose, named by what it shows: its name, its tag, and where it is now. */
function GameChoiceRow({ game, onChoose }: { game: GameChoice; onChoose: (game: GameChoice) => void }) {
  const id = useId()
  return (
    <li>
      <button
        type="button"
        aria-labelledby={`${id}-name ${id}-tag`}
        onClick={() => onChoose(game)}
        className="flex min-h-12 w-full items-center gap-3 px-3 py-2 text-left hover:bg-muted focus-visible:bg-muted focus-visible:outline-none"
      >
        <span className="min-w-0 flex-1">
          <span id={`${id}-name`} className="block truncate font-medium">
            {game.name}
          </span>
          <span id={`${id}-tag`} className="block truncate text-sm text-muted-foreground">
            {game.asset_id}
            {game.on && ` · on ${game.on}`}
          </span>
        </span>
      </button>
    </li>
  )
}

/**
 * Naming an outlet with no game: one field, starting from what its label
 * says when it says something ("West Neon"), empty on a spare's. Next asks
 * the server what it would write, as every change does.
 */
export function NameOutlet({
  outlet,
  strips,
  typed,
  onBack,
  onNext,
}: {
  outlet: Outlet
  strips: readonly Strip[]
  /** What was typed before, when coming back from its question. */
  typed?: string
  onBack: () => void
  onNext: (label: string) => void
}) {
  const [label, setLabel] = useState(typed ?? nameToStartFrom(outlet))
  const submit = (event: FormEvent) => {
    event.preventDefault()
    onNext(label)
  }
  return (
    <form onSubmit={submit} className="flex flex-col gap-3">
      <Back onBack={onBack} />
      <SheetTitle>Name {outletWhere(strips, outlet.plug_id)}</SheetTitle>
      <SheetDescription>What’s plugged in here, as the Kasa app will show it. Leave it empty to mark the outlet unused.</SheetDescription>
      <label className="flex flex-col gap-1">
        <span className="font-medium">Name</span>
        <input
          value={label}
          onChange={(event) => setLabel(event.target.value)}
          autoComplete="off"
          className="min-h-11 rounded-md border border-input bg-background px-3 text-base"
        />
      </label>
      <div className="flex justify-end">
        <Button type="submit" className="min-h-11">
          Next
        </Button>
      </div>
    </form>
  )
}

/** The labels a change will write, before → after, from the server's preview; then Cancel or the change. */
export function ConfirmChange({
  change,
  strips,
  sending,
  refusal,
  onBack,
  onSend,
}: {
  change: Change
  strips: readonly Strip[]
  sending: boolean
  /** Why the last send was refused, if it was. */
  refusal: string | null
  onBack: () => void
  onSend: (offMap: boolean) => void
}) {
  const preview = useQuery(relabelPreviewQuery(change))
  const queryClient = useQueryClient()
  // Ask who is looking again, so an ended session gets its banner.
  const sessionEnded = requestProblem(preview.error).kind === 'session_ended'
  useEffect(() => {
    if (sessionEnded) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, queryClient])
  // The game's relay now, for the warning to turn it off: live, else as the strips were read.
  // A naming has no game: nothing to turn off.
  const assetId = change.kind === 'label' ? null : change.assetId
  const live = useFloor((state) => (assetId === null ? undefined : state.live[assetId]?.relay))
  const read = strips.flatMap((strip) => strip.outlets).find((outlet) => assetId !== null && outlet.machine?.asset_id === assetId)?.relay
  // A refusal wins over an earlier plan: nothing is sent on a plan the latest question didn't get.
  const asked: Asked = preview.isError
    ? { kind: 'refused', text: relabelRefusalText(preview.error, 'checking', strips), retrying: preview.isFetching }
    : preview.data
      ? { kind: 'plan', plan: preview.data }
      : { kind: 'checking' }
  return (
    <ConfirmChangeView
      change={change}
      strips={strips}
      relay={live ?? read ?? null}
      asked={asked}
      sending={sending}
      refusal={refusal}
      onBack={onBack}
      onRetry={() => void preview.refetch()}
      onSend={onSend}
    />
  )
}

/** What the preview said: still asking, refused (and why), or the labels it would write. */
export type Asked = { kind: 'checking' } | { kind: 'refused'; text: string; retrying: boolean } | { kind: 'plan'; plan: RelabelPlan }

/** What ConfirmChange shows, given everything it found out. Also drawn by /_states. */
export function ConfirmChangeView({
  change,
  strips,
  relay,
  asked,
  sending,
  refusal,
  onBack,
  onRetry,
  onSend,
}: {
  change: Change
  strips: readonly Strip[]
  /** The game's relay now, for the warning to turn it off; null if unknown. */
  relay: 'on' | 'off' | null
  asked: Asked
  sending: boolean
  refusal: string | null
  onBack: () => void
  onRetry: () => void
  onSend: (offMap: boolean) => void
}) {
  const [offMap, setOffMap] = useState(true)
  const plan = asked.kind === 'plan' ? asked.plan : null
  const words = changeWords(change, plan?.writes ?? [], strips)
  const nothing = plan !== null && plan.writes.length === 0
  return (
    <>
      <SheetTitle>{words.title}</SheetTitle>
      <SheetDescription asChild>
        <div className="space-y-3">
          {(() => {
            switch (asked.kind) {
              case 'checking':
                return <p>Checking the outlets…</p>
              case 'refused':
                return <p className="font-medium text-foreground">{asked.text}</p>
              case 'plan':
                return nothing ? (
                  <p className="font-medium text-foreground">Nothing to do: it is that way already.</p>
                ) : (
                  <>
                    <Writes writes={asked.plan.writes} strips={strips} />
                    {changeWarnings(change, asked.plan, strips, relay).map((warning) => (
                      <p key={warning} className="rounded-md border-2 border-foreground/70 p-2 font-medium text-foreground">
                        {warning}
                      </p>
                    ))}
                    {words.cable && <p>{words.cable}</p>}
                  </>
                )
              default: {
                const unknown: never = asked
                throw new Error(`unknown preview: ${JSON.stringify(unknown)}`)
              }
            }
          })()}
        </div>
      </SheetDescription>
      {change.kind === 'free' && plan && !nothing && (
        <label className="flex min-h-11 items-center gap-3">
          <input type="checkbox" checked={offMap} onChange={(event) => setOffMap(event.target.checked)} className="size-5 shrink-0" />
          Also take {change.name} off the floor map
        </label>
      )}
      <output className="block font-medium text-destructive empty:hidden">{refusal}</output>
      <div className="flex justify-end gap-2">
        <Button variant="outline" className="min-h-11" disabled={sending} onClick={onBack}>
          {nothing ? 'Back' : 'Cancel'}
        </Button>
        {asked.kind === 'refused' && (
          <Button variant="outline" className="min-h-11" disabled={asked.retrying} onClick={onRetry}>
            Try again
          </Button>
        )}
        {plan && !nothing && (
          <Button className="min-h-11" disabled={sending} onClick={() => onSend(change.kind === 'free' && offMap)}>
            {sending ? 'Sending…' : words.confirm}
          </Button>
        )}
      </div>
    </>
  )
}

/** Each label: where, what it says, and what it will say; how the write went, once sent. */
function Writes({ writes, strips }: { writes: readonly (LabelWritePlan | LabelWrite)[]; strips: readonly Strip[] }) {
  return (
    <ol aria-label="Kasa labels" className="divide-y rounded-md border text-foreground">
      {writes.map((write) => (
        <li key={write.plug_id} className="space-y-0.5 px-3 py-2">
          <p className="text-sm text-muted-foreground">{outletWhere(strips, write.plug_id)}</p>
          <p className="font-mono break-words">
            <del className="text-muted-foreground">{write.before.trim() || '(none)'}</del> → {write.after}
          </p>
          {'phase' in write && (
            <p className={cn('text-sm', write.phase === 'failed' ? 'font-medium text-destructive' : 'text-muted-foreground')}>{writePhaseText(write)}</p>
          )}
        </li>
      ))}
    </ol>
  )
}

/** A change sent from this sheet: its writes as they go, how it ended, and the floor map after it. */
export function ChangeSent({
  relabelId,
  assetId,
  title,
  strips,
  onClose,
}: {
  relabelId: string | null
  assetId: string | null
  title: string
  strips: readonly Strip[]
  onClose: () => void
}) {
  const heard = useHeardRelabel()
  const mapLine = useRelabelMapLine(relabelId)
  const session = useSession().data
  const me = session?.kind === 'signed_in' ? session.actor : null
  const mine = heard && heard.relabel.relabel_id === relabelId ? heard : null
  return (
    <>
      <SheetTitle>
        {assetId === null ? (
          title
        ) : (
          <Link to={gamePath(assetId)} className="underline underline-offset-4">
            {title}
          </Link>
        )}
      </SheetTitle>
      <SheetDescription asChild>
        <div className="space-y-3">
          {relabelId === null ? (
            <p className="text-foreground">Nothing to do: it was that way already.</p>
          ) : mine ? (
            <ChangeStatus heard={mine} me={me} strips={strips} />
          ) : (
            // Put away, or another change took its place, before this sheet heard how it ended.
            <p className="font-medium text-destructive">Lost track of it. Look at the outlets to see where it is.</p>
          )}
          {mapLine && <MapLineText line={mapLine} />}
        </div>
      </SheetDescription>
      <div className="flex justify-end">
        <Button variant="outline" className="min-h-11" onClick={onClose}>
          Close
        </Button>
      </div>
    </>
  )
}

function MapLineText({ line }: { line: MapLine }) {
  const problem = line.kind === 'failed' || line.kind === 'lost' || line.kind === 'not_tried'
  return (
    <p aria-live="polite" className={cn('text-foreground', problem && 'font-medium text-destructive')}>
      {mapLineText(line)}
    </p>
  )
}

export function ChangeStatus({ heard, me, strips }: { heard: HeardRelabel; me: string | null; strips: readonly Strip[] }) {
  const headline = relabelHeadline(heard, me, strips)
  return (
    <>
      <output className={cn('block font-medium text-foreground', headline.tone === 'problem' && 'text-destructive')}>{headline.text}</output>
      <Writes writes={heard.relabel.writes} strips={strips} />
    </>
  )
}

/**
 * The floor's change of outlets on a strip's page, whoever started it: while
 * it runs, and how it ended until dismissed, so closing the sheet loses nothing.
 */
export function RelabelLine({ strips }: { strips: readonly Strip[] }) {
  const heard = useHeardRelabel()
  const mapLine = useRelabelMapLine(heard?.relabel.relabel_id ?? null)
  const session = useSession().data
  if (!heard || session?.kind !== 'signed_in') return null
  return (
    <RelabelLineView heard={heard} mapLine={mapLine} me={session.actor} strips={strips} onDismiss={() => useFloor.getState().dismissRelabel()} />
  )
}

/** What RelabelLine shows. Also drawn by /_states. */
export function RelabelLineView({
  heard,
  mapLine,
  me,
  strips,
  onDismiss,
}: {
  heard: HeardRelabel
  mapLine: MapLine | null
  me: string | null
  strips: readonly Strip[]
  onDismiss: () => void
}) {
  const headline = relabelHeadline(heard, me, strips)
  const ended = heard.heard === 'lost' || heard.relabel.state !== 'running'
  return (
    <section aria-label="Outlet change" className="mb-3 flex items-center gap-3 rounded-md border p-3">
      <div className="min-w-0 flex-1 space-y-1">
        <output className={cn('block font-medium', headline.tone === 'problem' && 'text-destructive')}>{headline.text}</output>
        {mapLine && <MapLineText line={mapLine} />}
      </div>
      {ended && (
        <Button variant="outline" className="min-h-11 shrink-0" onClick={onDismiss}>
          Dismiss
        </Button>
      )}
    </section>
  )
}
