// Moving a game to another outlet, taking it off the floor, and putting one
// on an open outlet (docs/app-v2/outlet_assignment.md, step 7; api_v2.md §6
// "Outlets"). Each is juice writing Kasa labels, one after another, the old
// outlet cleared first; the app shows them before they are sent, then how
// each went, from the stream's `relabel` frames.
import type { FloorMap, LabelWrite, LabelWritePlan, Place, Relabel, RelabelPlan, Strip } from '@/api/schema'
import { requestProblem } from '@/api/client'
import { who } from './commands'
import { gamesMatching } from './search'
import type { Session } from './session'
import { isPlug, isSpareLabel, labelNote, stripName, stripsInFloorOrder, UNUSED, whereOnStrip, type Outlet } from './strips'

/**
 * A change as this client last heard of it: `live` while the stream tells of
 * it, `lost` when a new connection found none running before the stream said
 * how it ended.
 */
export type HeardRelabel = { heard: 'live' | 'lost'; relabel: Relabel }

/**
 * What someone asked for: this game on this outlet (replacing the game named
 * there, if any), this outlet's game off the floor, or this outlet (with no
 * game) named as typed; empty marks it unused.
 */
export type Change =
  | { kind: 'put'; plugId: number; assetId: string; name: string; replacing?: string }
  | { kind: 'free'; plugId: number; assetId: string; name: string }
  | { kind: 'label'; plugId: number; label: string }


/** An outlet as staff say it: "Row 6, outlet 1", or a plug by what it is called. */
export function outletWhere(strips: readonly Strip[], plugId: number): string {
  for (const strip of strips) {
    const outlet = strip.outlets.find((each) => each.plug_id === plugId)
    if (outlet) return isPlug(strip) ? `${stripName(strip)}, ${whereOnStrip(strip, null)}` : whereOnStrip(strip, outlet.outlet)
  }
  return 'an outlet juice doesn’t list'
}

/** Where a game can be moved to: every outlet with no game on a strip juice can reach, strip by strip as the room has them. */
export function openOutletsByStrip(strips: readonly Strip[], places: readonly Place[]): { strip: Strip; outlets: Outlet[] }[] {
  return stripsInFloorOrder(strips, places)
    .filter((strip) => strip.status === 'reachable')
    .map((strip) => ({ strip, outlets: strip.outlets.filter((outlet) => outlet.machine === null) }))
    .filter((each) => each.outlets.length > 0)
}

/** A game to put on an outlet, and where it is now, if anywhere. */
export interface GameChoice {
  asset_id: string
  name: string
  on: string | null
}

/**
 * Every FlipFix game (the floor map's placed and unplaced games are all of
 * them, api_v2.md §4), matching `query`, by name: those on no outlet, and
 * those on one, which putting here moves.
 */
export function gamesToPut(map: FloorMap, strips: readonly Strip[], query: string): { onNoOutlet: GameChoice[]; onAnOutlet: GameChoice[] } {
  const plugged = new Map<string, number>()
  for (const strip of strips) {
    for (const outlet of strip.outlets) {
      if (outlet.machine && !plugged.has(outlet.machine.asset_id)) plugged.set(outlet.machine.asset_id, outlet.plug_id)
    }
  }
  const games: GameChoice[] = [...map.places, ...map.unplaced].map(({ asset_id, name }) => {
    const plug = plugged.get(asset_id)
    return { asset_id, name: name ?? asset_id, on: plug === undefined ? null : outletWhere(strips, plug) }
  })
  const found = [...gamesMatching(games, query)].sort((a, b) => a.name.localeCompare(b.name))
  return { onNoOutlet: found.filter((game) => game.on === null), onAnOutlet: found.filter((game) => game.on !== null) }
}

// An asset tag, as juice finds one in a label (`juice/identity.py`): a name may hold none.
const ASSET_TAG = /M\d+/

/** What the name field starts from: what the label says, unless it is a spare's or could never be a name. */
export function nameToStartFrom(outlet: Outlet): string {
  const note = labelNote(outlet)
  return note === null || ASSET_TAG.test(note) ? '' : note
}

/** What a change is about, for the sheet that follows it: its game, or the outlet a naming is of. */
export function changeAbout(change: Change, strips: readonly Strip[]): { title: string; assetId: string | null } {
  return change.kind === 'label' ? { title: outletWhere(strips, change.plugId), assetId: null } : { title: change.name, assetId: change.assetId }
}

/** What the confirmation says: its question, its button, and what to do with the cable (nothing, for a name). */
export function changeWords(
  change: Change,
  writes: readonly LabelWritePlan[],
  strips: readonly Strip[],
): { title: string; confirm: string; cable: string | null } {
  switch (change.kind) {
    case 'put': {
      const where = outletWhere(strips, change.plugId)
      const cable = 'Plug it into the new outlet as well: juice follows the label, not the cable.'
      return writes.some((write) => write.action === 'unassign')
        ? { title: `Move ${change.name} to ${where}?`, confirm: 'Move', cable }
        : { title: `Put ${change.name} on ${where}?`, confirm: 'Put it here', cable }
    }
    case 'free':
      return { title: `Take ${change.name} off the floor?`, confirm: 'Take off the floor', cable: 'Unplug it when you move it.' }
    case 'label': {
      const where = outletWhere(strips, change.plugId)
      // The label juice will write, once the preview says: the name trimmed, or Unused.
      const label = writes[0]?.after ?? (change.label.trim() || UNUSED)
      return label === UNUSED
        ? { title: `Mark ${where} unused?`, confirm: 'Mark unused', cable: null }
        : { title: `Name ${where} “${label}”?`, confirm: 'Name it', cable: null }
    }
    default: {
      const unknown: never = change
      throw new Error(`unknown change: ${JSON.stringify(unknown)}`)
    }
  }
}

/**
 * What to know before sending: the game is on where it is being unplugged
 * (`relay` is its relay now, null if unknown); the outlet it goes on is
 * labelled for something, or something there draws; the name was shortened.
 */
export function changeWarnings(change: Change, plan: RelabelPlan, strips: readonly Strip[], relay: 'on' | 'off' | null): string[] {
  const warnings: string[] = []
  if (change.kind !== 'label' && relay === 'on' && plan.writes.some((write) => write.action === 'unassign')) {
    warnings.push(`${change.name} is on. Turn it off before you unplug it.`)
  }
  const target = plan.writes.find((write) => write.action === 'assign')
  const outlet = target && strips.flatMap((strip) => strip.outlets).find((each) => each.plug_id === target.plug_id)
  if (outlet) {
    const note = labelNote(outlet)
    const drawing = outlet.relay === 'on' && (outlet.draw_watts ?? 0) > 0 ? `something on it is drawing ${Math.round(outlet.draw_watts ?? 0)} W` : null
    if (note !== null) warnings.push(`This outlet is labelled “${note}”. That label is replaced${drawing ? `, and ${drawing}` : ''}.`)
    else if (drawing) warnings.push(`Something on this outlet is drawing ${Math.round(outlet.draw_watts ?? 0)} W.`)
  }
  const named = change.kind === 'label' ? plan.writes[0]?.after : undefined
  if (named !== undefined && named !== UNUSED && isSpareLabel(named)) {
    const fix = /unused/i.test(named) ? 'Leave “unused” out to show it.' : `Say what is plugged in, such as “${named.trim()} sign”.`
    warnings.push(`“${named}” reads as a spare outlet’s label, so the outlet will show no name. ${fix}`)
  }
  if (plan.shortened) warnings.push('The name is shortened to fit the Kasa label. The asset tag in it is what counts.')
  return warnings
}

/**
 * The outlet sheet's Move and Take off the floor, or its Put a game here:
 * for someone who can switch power, held back while juice can't reach the
 * strip, since the label couldn't be written. Nothing for anyone not signed in.
 */
export type LabelActions = { kind: 'hidden' } | { kind: 'not_allowed' } | { kind: 'buttons'; blocked: string | null }

export function labelActions(session: Session, strip: Strip): LabelActions {
  if (session.kind !== 'signed_in') return { kind: 'hidden' }
  if (!session.canControlPower) return { kind: 'not_allowed' }
  return { kind: 'buttons', blocked: strip.status === 'reachable' ? null : 'juice can’t reach this strip, so its labels can’t be changed now.' }
}

export const NOT_ALLOWED_TO_CHANGE = 'Your account can’t change outlets.'

/** How far a change has got: each write counts once sent, and again once answered. */
function progress(relabel: Relabel): number {
  return relabel.writes.reduce((sum, write) => sum + (write.phase === 'waiting' ? 0 : write.phase === 'pending' ? 1 : 2), 0)
}

/**
 * Word of a change, from the stream or an answer: the change to show now, or
 * null if what is held is newer. Answers and frames cross, so older word of
 * the same change never undoes newer.
 */
export function laterRelabel(held: HeardRelabel | null, word: Relabel): Relabel | null {
  if (!held) return word
  // One change runs at a time, so word of one older than the change held is
  // a late answer: that one ended unheard.
  if (held.relabel.relabel_id !== word.relabel_id) return isOlder(word, held.relabel) ? null : word
  const heldEnded = held.heard === 'live' && held.relabel.state !== 'running'
  if (word.state !== 'running') return heldEnded ? null : word
  if (heldEnded) return null
  return held.heard === 'lost' || progress(word) > progress(held.relabel) ? word : null
}

/** Whether `a` started before `b`. */
export function isOlder(a: Relabel, b: Relabel): boolean {
  return Date.parse(a.started_at) < Date.parse(b.started_at)
}

type Doing = 'move' | 'put' | 'free' | 'label'

function doing(relabel: Relabel): Doing {
  if (relabel.kind === 'free' || relabel.kind === 'label') return relabel.kind
  return relabel.writes.some((write) => write.action === 'unassign') ? 'move' : 'put'
}

/** The game a change is about; a naming has none, and says its outlet instead. */
function gameOf(relabel: Relabel): string {
  return relabel.name ?? relabel.asset_id ?? 'the game'
}

/** The label a naming writes. */
function nameOf(relabel: Relabel): string {
  return relabel.writes[0]?.after ?? UNUSED
}

/** "moving Comet", "putting Comet on Row 6, outlet 2", "taking Comet off the floor". */
function doingText(relabel: Relabel, strips: readonly Strip[]): string {
  const what = doing(relabel)
  switch (what) {
    case 'move':
      return `moving ${gameOf(relabel)}`
    case 'put':
      return `putting ${gameOf(relabel)} on ${outletWhere(strips, relabel.plug_id)}`
    case 'free':
      return `taking ${gameOf(relabel)} off the floor`
    case 'label':
      return `naming ${outletWhere(strips, relabel.plug_id)}`
    default: {
      const unknown: never = what
      throw new Error(`unknown change: ${String(unknown)}`)
    }
  }
}

export interface Headline {
  text: string
  tone: 'progress' | 'done' | 'problem'
}

const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1)

/** What a change is doing, or how it ended, in a line. */
export function relabelHeadline(heard: HeardRelabel, me: string | null, strips: readonly Strip[]): Headline {
  const { relabel } = heard
  const where = outletWhere(strips, relabel.plug_id)
  const what = doing(relabel)
  if (heard.heard === 'lost') {
    return { text: `Lost track of ${doingText(relabel, strips)}. Look at the outlets to see where it is.`, tone: 'problem' }
  }
  switch (relabel.state) {
    case 'running': {
      const words = what === 'move' ? `moving ${gameOf(relabel)} to ${where}` : doingText(relabel, strips)
      return { text: relabel.started_by === me ? `${capital(words)}…` : `${who(relabel.started_by)} is ${words}…`, tone: 'progress' }
    }
    case 'done': {
      const game = gameOf(relabel)
      const named = nameOf(relabel) === UNUSED ? `Marked ${where} unused.` : `Named ${where} “${nameOf(relabel)}”.`
      const text = { move: `Moved ${game} to ${where}.`, put: `Put ${game} on ${where}.`, free: `Took ${game} off the floor.`, label: named }[what]
      return { text, tone: 'done' }
    }
    case 'failed': {
      const game = gameOf(relabel)
      const tried = { move: `move ${game}`, put: `put ${game} on ${where}`, free: `take ${game} off the floor`, label: `name ${where}` }[what]
      // The old outlet cleared, and the new one not known to be labelled.
      const halfway = what === 'move' && relabel.writes.some((write) => write.action === 'unassign' && write.phase === 'done')
      // Otherwise the strip may have taken a label juice couldn't record: the write says which.
      // Even then the new outlet may have taken its label, unrecorded: say where to look first.
      const left = halfway
        ? `Its old outlet is cleared: if ${where}’s label isn’t ${game}’s, put it on an outlet again.`
        : 'Look at the outlet to see where it stands.'
      return { text: `Couldn’t ${tried}. ${left}`, tone: 'problem' }
    }
    default: {
      const unknown: never = relabel.state
      throw new Error(`unknown relabel state: ${String(unknown)}`)
    }
  }
}

/** How one label write is going. */
export function writePhaseText(write: LabelWrite): string {
  switch (write.phase) {
    case 'waiting':
      return 'Waiting'
    case 'pending':
      return 'Writing…'
    case 'done':
      return 'Done'
    case 'failed':
      return `Failed: ${write.error ?? 'no reason given'}`
    case 'not_sent':
      return 'Not sent'
    default: {
      const unknown: never = write.phase
      throw new Error(`unknown write phase: ${String(unknown)}`)
    }
  }
}

/**
 * Why a change can't be made (`checking`, the preview) or wasn't (`sending`):
 * who holds the floor's one change, the game on the outlet now, or juice's
 * own reason. A change sent with no answer may have started.
 */
export function relabelRefusalText(error: unknown, when: 'checking' | 'sending', strips: readonly Strip[]): string {
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return 'Your session ended. Sign in again to change outlets.'
    case 'not_allowed':
      return NOT_ALLOWED_TO_CHANGE
    case 'answered': {
      const { code, detail, message } = problem.error
      if (code === 'relabel_in_flight' && detail?.relabel) {
        return `${who(detail.relabel.started_by)} is already ${doingText(detail.relabel, strips)}. Try again when that’s done.`
      }
      if (code === 'outlet_changed') {
        return `The outlet changed while you were looking: ${detail?.machine ? `${detail.machine.name} is on it now` : 'it has no game now'}.`
      }
      if (code === 'outlet_taken' && detail?.machine) return `${detail.machine.name} is on this outlet now. Take it off first.`
      return `juice refused: ${message}`
    }
    case 'no_answer':
      return when === 'sending'
        ? 'No answer from juice, so it may have started. Look at the outlets before trying again.'
        : 'juice didn’t answer in time. Try again in a moment.'
    case 'unreachable':
      return 'Can’t reach juice. Check the connection, then try again.'
    case 'unknown':
      return 'Something went wrong. Look at the outlets before trying again.'
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}

/**
 * Whether a change, once seen in the sheet, leaves nothing for the strip's
 * page to say: it ended, and the floor map step asked for, if any, went as
 * asked. Otherwise the page keeps saying it until dismissed.
 */
export function nothingMoreToSay(heard: HeardRelabel, line: MapLine | null): boolean {
  if (heard.heard === 'lost' || heard.relabel.state === 'running') return false
  return line === null || line.kind === 'saved' || line.kind === 'not_on_it'
}

/**
 * Taking a game off the floor map as well, once its outlet is free: not tried
 * when the outlet wasn't freed, unknown when track of the change was lost
 * (it may have ended while this client wasn't listening), or a save's outcome.
 */
export type MapLine =
  | { kind: 'saving' }
  | { kind: 'saved' }
  | { kind: 'not_on_it' }
  | { kind: 'not_tried' }
  | { kind: 'lost' }
  | { kind: 'failed'; why: string }

export function mapLineText(line: MapLine): string {
  switch (line.kind) {
    case 'saving':
      return 'Taking it off the floor map…'
    case 'saved':
      return 'Taken off the floor map.'
    case 'not_on_it':
      return 'It wasn’t on the floor map.'
    case 'not_tried':
      return 'Left on the floor map, since its outlet wasn’t freed.'
    case 'lost':
      return 'Still on the floor map: juice lost track of the change. If its outlet is free, take it off in Edit floor map.'
    case 'failed':
      return `Its outlet is free, but it is still on the floor map: ${line.why} Take it off in Edit floor map.`
    default: {
      const unknown: never = line
      throw new Error(`unknown map line: ${JSON.stringify(unknown)}`)
    }
  }
}
