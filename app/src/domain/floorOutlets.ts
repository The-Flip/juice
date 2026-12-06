// The outlets a floor map save changes (docs/app-v2/outlet_assignment.md,
// step 9): Review asks about each game the draft brings to a spot and each
// one it takes off that is on an outlet, and Save carries out the answers,
// one change at a time, once the map has saved. Nothing is assumed about a
// game on an outlet: it keeps it unless told otherwise.
import type { Change as MapChange, Spot } from './floorEdit'
import { gameOutlet } from './looseEnds'
import { outletWhere } from './relabels'
import { stripPath, type Strip } from './strips'

/** An outlet as Review and the changes say it, with its strip's page. */
export interface OutletAt {
  plugId: number
  where: string
  stripPath: string
}

/** A game the draft takes off the map that is on an outlet. */
export interface Leaving {
  assetId: string
  name: string
  outlet: OutletAt
}

/**
 * A game the draft puts on the map (`newToMap`) or moves, and the outlet it
 * is on now. Its pair is the game that stood at the spot it takes, leaving,
 * on an outlet: the one it replaces, whose outlet it can have.
 */
export interface Arriving {
  assetId: string
  name: string
  newToMap: boolean
  on: OutletAt | null
  pair: Leaving | null
}

export interface OutletQuestions {
  arriving: Arriving[]
  leaving: Leaving[]
}

/** What Review asks about the outlets, from the draft's changes and the strips. */
export function outletQuestions(draft: readonly MapChange[], strips: readonly Strip[], nameOf: (assetId: string) => string): OutletQuestions {
  const at = (assetId: string): OutletAt | null => {
    const on = gameOutlet(strips, assetId)
    return on && outletAt(strips, on.outlet.plug_id)
  }
  const leaving: (Leaving & { from: Spot })[] = draft.flatMap((change) => {
    if (change.kind !== 'taken_off') return []
    const outlet = at(change.asset_id)
    return outlet ? [{ assetId: change.asset_id, name: nameOf(change.asset_id), outlet, from: change.from }] : []
  })
  const arriving = draft.flatMap((change) => {
    if (change.kind === 'taken_off') return []
    const left = leaving.find((each) => each.from.column === change.to.column && each.from.row === change.to.row)
    const newToMap = change.kind === 'placed'
    return [{ assetId: change.asset_id, name: nameOf(change.asset_id), newToMap, on: at(change.asset_id), pair: left ? withoutSpot(left) : null }]
  })
  return { arriving, leaving: leaving.map(withoutSpot) }
}

function withoutSpot({ assetId, name, outlet }: Leaving): Leaving {
  return { assetId, name, outlet }
}

function outletAt(strips: readonly Strip[], plugId: number): OutletAt {
  const strip = strips.find((each) => each.outlets.some((outlet) => outlet.plug_id === plugId))
  return { plugId, where: outletWhere(strips, plugId), stripPath: strip ? stripPath(strip.device_id) : '/outlets' }
}

/** What to do with an arriving game's outlet: nothing, take its pair's, or another chosen from the list. */
export type OutletChoice = { kind: 'no_change' } | { kind: 'pair' } | { kind: 'outlet'; plugId: number }

/** Review's choices, by game; a game not in it has its first choice. */
export type OutletChoices = Readonly<Record<string, OutletChoice>>

/**
 * Its pair's outlet for a game new to the map on no outlet, as a replacement
 * wants; otherwise no change. A game already on the map may only have been
 * pushed into the spot, so its pair's outlet is offered but not chosen.
 */
export function firstChoice(game: Arriving): OutletChoice {
  return game.pair && !game.on && game.newToMap ? { kind: 'pair' } : { kind: 'no_change' }
}

export function choiceOf(choices: OutletChoices, game: Arriving): OutletChoice {
  return choices[game.assetId] ?? firstChoice(game)
}

/** The name of the game taking a leaving game's outlet, while it is chosen to; null when none is. */
export function handedOver(leaving: Leaving, questions: OutletQuestions, choices: OutletChoices): string | null {
  const taker = questions.arriving.find((game) => game.pair?.assetId === leaving.assetId && choiceOf(choices, game).kind === 'pair')
  return taker?.name ?? null
}

/** The outlets other games chose from the list in this review: left out of this game's list. */
export function outletsChosenByOthers(questions: OutletQuestions, choices: OutletChoices, assetId: string): Set<number> {
  const chosen = new Set<number>()
  for (const game of questions.arriving) {
    const choice = choiceOf(choices, game)
    if (game.assetId !== assetId && choice.kind === 'outlet') chosen.add(choice.plugId)
  }
  return chosen
}

/**
 * The games a save brought onto the map that were on no outlet and still
 * are, as far as its outlet changes went: left unplugged, or put on an
 * outlet by a change that failed or wasn't tried. Save ends with Plug in for each.
 */
export function notPluggedIn(arriving: readonly Arriving[], run: readonly OutletRun[] | null): { assetId: string; name: string }[] {
  const plugged = (assetId: string) => run?.some((step) => step.kind === 'put' && step.assetId === assetId && step.state.kind === 'done') ?? false
  return arriving.filter((game) => !game.on && !plugged(game.assetId)).map(({ assetId, name }) => ({ assetId, name }))
}

/**
 * One outlet change a save makes: a game put on an outlet, replacing the
 * game there when `replacing` is set, or a leaving game's outlet freed.
 */
export interface OutletStep extends OutletAt {
  kind: 'put' | 'free'
  assetId: string
  name: string
  replacing: Leaving | null
}

/**
 * The changes Review's answers make, in the order they run: games put on
 * outlets first, then outlets freed, except those handed over to a game
 * or unticked (`keep`).
 */
export function outletSteps(questions: OutletQuestions, choices: OutletChoices, keep: ReadonlySet<string>, strips: readonly Strip[]): OutletStep[] {
  const puts = questions.arriving.flatMap((game): OutletStep[] => {
    const choice = choiceOf(choices, game)
    switch (choice.kind) {
      case 'no_change':
        return []
      case 'pair':
        return game.pair ? [{ kind: 'put' as const, assetId: game.assetId, name: game.name, ...game.pair.outlet, replacing: game.pair }] : []
      case 'outlet':
        return [{ kind: 'put' as const, assetId: game.assetId, name: game.name, ...outletAt(strips, choice.plugId), replacing: null }]
      default: {
        const unknown: never = choice
        throw new Error(`unknown outlet choice: ${JSON.stringify(unknown)}`)
      }
    }
  })
  const frees: OutletStep[] = questions.leaving
    .filter((game) => !keep.has(game.assetId) && handedOver(game, questions, choices) === null)
    .map((game) => ({ kind: 'free', assetId: game.assetId, name: game.name, ...game.outlet, replacing: null }))
  return [...puts, ...frees]
}

/**
 * How one change after a save went: `why` it failed is a sentence or two.
 * Not tried: an earlier one stopped the rest, or the page was left.
 */
export type OutletState = { kind: 'waiting' } | { kind: 'changing' } | { kind: 'done' } | { kind: 'failed'; why: string } | { kind: 'not_tried' }

export type OutletRun = OutletStep & { state: OutletState }

/** Whether a save's outlet changes are still going: one waiting, or being changed now. */
export function stillChanging(run: readonly OutletRun[] | null): boolean {
  return run?.some((each) => each.state.kind === 'waiting' || each.state.kind === 'changing') ?? false
}

/** What one change is: "Row 5, outlet 4: Pokemon → Godzilla". */
export function outletStepText(step: OutletStep): string {
  if (step.kind === 'free') return `Free ${step.name}’s outlet, ${step.where}`
  return step.replacing ? `${step.where}: ${step.replacing.name} → ${step.name}` : `${step.name} onto ${step.where}`
}

export function outletStateText(state: OutletState): string {
  switch (state.kind) {
    case 'waiting':
      return 'Waiting'
    case 'changing':
      return 'Changing…'
    case 'done':
      return 'Done'
    case 'failed':
      return `Not done. ${state.why}`
    case 'not_tried':
      return 'Not done. Change it from its strip.'
    default: {
      const unknown: never = state
      throw new Error(`unknown outlet state: ${JSON.stringify(unknown)}`)
    }
  }
}

/** The line over a save's outlet changes: which it is on, all done, or how far it got. */
export function outletRunHeadline(run: readonly OutletRun[]): { text: string; tone: 'normal' | 'problem' } {
  const total = run.length
  const done = run.filter((each) => each.state.kind === 'done').length
  const at = run.findIndex((each) => each.state.kind === 'changing' || each.state.kind === 'waiting')
  if (at >= 0) return { text: total === 1 ? 'Changing the outlet…' : `Changing outlet ${at + 1} of ${total}…`, tone: 'normal' }
  if (done === total) return { text: total === 1 ? 'Outlet changed.' : 'Outlets changed.', tone: 'normal' }
  return { text: `Changed ${done} of ${total} outlet${total === 1 ? '' : 's'}.`, tone: 'problem' }
}
