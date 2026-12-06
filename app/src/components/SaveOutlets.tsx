import type { ReactNode } from 'react'
import { ChevronLeft } from 'lucide-react'
import { Link } from 'react-router'
import { OpenOutlets } from '@/components/OutletChanges'
import { Button } from '@/components/ui/button'
import {
  choiceOf,
  handedOver,
  outletRunHeadline,
  outletsChosenByOthers,
  outletStateText,
  outletStepText,
  stillChanging,
  type Arriving,
  type OutletChoice,
  type OutletChoices,
  type OutletQuestions,
  type OutletRun,
} from '@/domain/floorOutlets'
import { openOutletsNearest, plugInPath } from '@/domain/looseEnds'
import { outletWhere } from '@/domain/relabels'
import type { Place } from '@/api/schema'
import type { Strip } from '@/domain/strips'
import { cn } from '@/lib/utils'

/**
 * Review's outlets: for each game the draft brings to a spot, whether its
 * outlet changes, and for each it takes off that is on an outlet, whether
 * that is freed (docs/app-v2/outlet_assignment.md, step 9). Every choice is
 * on the sheet; `onAnother` opens the list of open outlets for a game, and
 * the outlet chosen there is a choice of its own until another is taken.
 */
export function OutletQuestionsAsked({
  questions,
  choices,
  keep,
  strips,
  disabled,
  onChoose,
  onKeep,
  onAnother,
}: {
  questions: OutletQuestions
  choices: OutletChoices
  keep: ReadonlySet<string>
  strips: readonly Strip[]
  disabled: boolean
  onChoose: (assetId: string, choice: OutletChoice) => void
  onKeep: (assetId: string, kept: boolean) => void
  onAnother: (assetId: string) => void
}) {
  if (questions.arriving.length === 0 && questions.leaving.length === 0) return null
  return (
    <section aria-label="Outlets" className="space-y-3">
      <h3 className="font-semibold">Outlets</h3>
      {questions.arriving.map((game) => (
        <ArrivingChoices
          key={game.assetId}
          game={game}
          choice={choiceOf(choices, game)}
          strips={strips}
          disabled={disabled}
          onChoose={(choice) => onChoose(game.assetId, choice)}
          onAnother={() => onAnother(game.assetId)}
        />
      ))}
      {questions.leaving.map((game) => {
        const taker = handedOver(game, questions, choices)
        return taker ? (
          <p key={game.assetId}>
            <span className="font-medium">{game.name}</span>’s outlet ({game.outlet.where}) goes to {taker}.
          </p>
        ) : (
          <label key={game.assetId} className="flex min-h-11 items-center gap-3">
            <input
              type="checkbox"
              checked={!keep.has(game.assetId)}
              disabled={disabled}
              onChange={(event) => onKeep(game.assetId, !event.target.checked)}
              className="size-5 shrink-0"
            />
            <span>
              Free {game.name}’s outlet ({game.outlet.where})
            </span>
          </label>
        )
      })}
      <p className="text-sm text-muted-foreground">Changed one at a time once the map is saved. A freed outlet’s label becomes Unused.</p>
    </section>
  )
}

function ArrivingChoices({
  game,
  choice,
  strips,
  disabled,
  onChoose,
  onAnother,
}: {
  game: Arriving
  choice: OutletChoice
  strips: readonly Strip[]
  disabled: boolean
  onChoose: (choice: OutletChoice) => void
  onAnother: () => void
}) {
  const group = `outlet-${game.assetId}`
  return (
    <fieldset>
      <legend className="font-medium">{game.name}</legend>
      <Radio name={group} checked={choice.kind === 'no_change'} disabled={disabled} onChange={() => onChoose({ kind: 'no_change' })}>
        {game.on ? `No change: stays on ${game.on.where}` : 'No change: not plugged in'}
      </Radio>
      {game.pair && (
        <Radio name={group} checked={choice.kind === 'pair'} disabled={disabled} onChange={() => onChoose({ kind: 'pair' })}>
          {game.pair.name}’s outlet, {game.pair.outlet.where}
        </Radio>
      )}
      {choice.kind === 'outlet' && (
        <Radio name={group} checked disabled={disabled} onChange={() => {}}>
          {outletWhere(strips, choice.plugId)}
        </Radio>
      )}
      {/* A button, not a radio: moving through the choices with the arrow keys mustn't open the list. */}
      <Button variant="outline" disabled={disabled} onClick={onAnother} aria-label={`Another outlet for ${game.name}`}>
        Another outlet…
      </Button>
    </fieldset>
  )
}

function Radio({ name, checked, disabled, onChange, children }: { name: string; checked: boolean; disabled: boolean; onChange: () => void; children: ReactNode }) {
  return (
    <label className="flex min-h-11 flex-1 items-center gap-3">
      <input type="radio" name={name} checked={checked} disabled={disabled} onChange={onChange} className="size-5 shrink-0" />
      <span>{children}</span>
    </label>
  )
}

/** The open outlets for one arriving game, nearest it first, leaving out those other games chose; in Review's sheet. */
export function ChooseOutlet({
  game,
  questions,
  choices,
  strips,
  places,
  onChoose,
  onBack,
}: {
  game: Arriving
  questions: OutletQuestions
  choices: OutletChoices
  strips: readonly Strip[]
  places: readonly Place[]
  onChoose: (plugId: number) => void
  onBack: () => void
}) {
  const taken = outletsChosenByOthers(questions, choices, game.assetId)
  const groups = openOutletsNearest(strips, places, game.assetId)
    .map((group) => ({ ...group, outlets: group.outlets.filter((outlet) => !taken.has(outlet.plug_id)) }))
    .filter((group) => group.outlets.length > 0)
  return (
    <section aria-label={`An outlet for ${game.name}`} className="space-y-3">
      <button type="button" className="-ml-2 inline-flex min-h-11 items-center gap-1 pr-2 text-muted-foreground" onClick={onBack}>
        <ChevronLeft aria-hidden className="size-5" />
        Back to the review
      </button>
      <h3 className="font-semibold">An outlet for {game.name}</h3>
      <p className="text-sm text-muted-foreground">Strips whose games stand nearest it come first.</p>
      <OpenOutlets groups={groups} onChoose={onChoose} />
    </section>
  )
}

/**
 * After a save took: that it did, each outlet change as it goes, and the
 * games left on no outlet, each to plug in, once the changes are done.
 */
export function AfterSave({
  said,
  run,
  plugIn,
  onDone,
}: {
  said: string
  run: readonly OutletRun[] | null
  plugIn: readonly { assetId: string; name: string }[]
  onDone: () => void
}) {
  const busy = stillChanging(run)
  const headline = run && run.length > 0 ? outletRunHeadline(run) : null
  return (
    <section aria-label="Saved" className="space-y-3">
      <p className="font-medium">{said}</p>
      {run && headline && (
        <div className="space-y-1">
          <output className={cn('block font-medium', headline.tone === 'problem' && 'text-destructive')}>{headline.text}</output>
          {busy && <p className="text-sm">Stay on this page until they are done: leaving changes no more.</p>}
          <ul aria-label="Outlet changes" className="space-y-1">
            {run.map((each) => (
              <li key={`${each.kind}-${each.assetId}`}>
                <span className="block">{outletStepText(each)}</span>
                {each.state.kind === 'failed' || each.state.kind === 'not_tried' ? (
                  <span className="block text-sm font-medium text-destructive">
                    {outletStateText(each.state)}{' '}
                    <Link to={each.stripPath} className="underline underline-offset-4" aria-label={`The strip for ${each.name}`}>
                      Its strip
                    </Link>
                  </span>
                ) : (
                  <span className="block text-sm text-muted-foreground">{outletStateText(each.state)}</span>
                )}
              </li>
            ))}
          </ul>
        </div>
      )}
      {!busy && plugIn.length > 0 && (
        <div>
          <h3 className="font-medium">Not plugged in</h3>
          <ul>
            {plugIn.map((game) => (
              <li key={game.assetId} className="flex items-center gap-3 py-1">
                <span className="min-w-0 flex-1 truncate">{game.name}</span>
                <Button asChild variant="outline">
                  <Link to={plugInPath(game.assetId)} aria-label={`Plug in ${game.name}`}>
                    Plug in
                  </Link>
                </Button>
              </li>
            ))}
          </ul>
        </div>
      )}
      <div className="flex justify-end">
        <Button onClick={onDone} disabled={busy}>
          Done
        </Button>
      </div>
    </section>
  )
}
