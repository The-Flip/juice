// A machine, in words: how the Machines spoke orders them, and what a
// machine's page says about one.
import { ApiError } from '@/api/client'
import type { Machine } from '@/api/schema'
import { durationText } from '@/domain/duration'
import type { Status } from '@/domain/status'

// FlipFix's rule (`strip_leading_articles`). FlipFix applies it to the machine's
// model name and juice only has the machine's own name, so the two lists can
// differ where those differ ("Pokemon (Premium)").
const LEADING_ARTICLE = /^(The|A|An)\s+/i

/** A machine's page: by asset tag, never by outlet, so a link survives the machine moving (IA §1). */
export function machinePath(assetId: string): string {
  return `/m/${encodeURIComponent(assetId)}`
}

/** The name a machine is filed under: "The Addams Family" under A. */
export function sortName(name: string): string {
  return name.replace(LEADING_ARTICLE, '') || name
}

const byWords = new Intl.Collator('en', { sensitivity: 'base' })

const byName = (a: Machine, b: Machine) =>
  byWords.compare(sortName(a.name), sortName(b.name)) || byWords.compare(a.asset_id, b.asset_id)

/** A–Z by sort name; machines with the same name by asset tag, so the order is stable. */
export function machinesByName(machines: readonly Machine[]): Machine[] {
  return [...machines].sort(byName)
}

/** How the Machines list is sorted: A–Z, by status, or by the year the machine was made. */
export type MachineSort = 'name' | 'status' | 'year'

export const MACHINE_SORTS: readonly MachineSort[] = ['name', 'status', 'year']

/** The sort an address asks for (`?sort=`): A–Z unless it names another. */
export function machineSortFrom(param: string | null): MachineSort {
  return param === 'status' || param === 'year' ? param : 'name'
}

export function sortLabel(sort: MachineSort): string {
  switch (sort) {
    case 'name':
      return 'A–Z'
    case 'status':
      return 'Status'
    case 'year':
      return 'Year'
    default: {
      const unknown: never = sort
      throw new Error(`unknown sort: ${String(unknown)}`)
    }
  }
}

/** Trouble first, then what's in use, then on, then off: what the front desk looks for. */
// A table, not a list, so a status the API adds fails the type check here.
const STATUS_RANK: Readonly<Record<Status, number>> = {
  unreachable: 0,
  abandoned: 1,
  no_draw: 2,
  playing: 3,
  attract: 4,
  powered: 5,
  off: 6,
}

/**
 * The list in the order asked for, A–Z within a status or a year. `statusOf`
 * gives a machine's status as it is now (the stream's), not as the list was read.
 */
export function machinesSorted(machines: readonly Machine[], sort: MachineSort, statusOf: (machine: Machine) => Status): Machine[] {
  switch (sort) {
    case 'name':
      return machinesByName(machines)
    case 'status':
      return [...machines].sort((a, b) => STATUS_RANK[statusOf(a)] - STATUS_RANK[statusOf(b)] || byName(a, b))
    case 'year':
      // No year: last.
      return [...machines].sort((a, b) => (a.year ?? Infinity) - (b.year ?? Infinity) || byName(a, b))
    default: {
      const unknown: never = sort
      throw new Error(`unknown sort: ${String(unknown)}`)
    }
  }
}

/** Which way a lock holds the machine, or null when it is not locked. */
export function lockLabel(lockMode: Machine['lock_mode']): string | null {
  switch (lockMode) {
    case 'on':
      return 'Locked on'
    case 'off':
      return 'Locked off'
    case null:
      return null
    default: {
      const unknown: never = lockMode
      throw new Error(`unknown lock mode: ${String(unknown)}`)
    }
  }
}

export function machineCount(count: number): string {
  if (count === 0) return 'No machines'
  return count === 1 ? '1 machine' : `${count} machines`
}

/**
 * How long the machine has been as it is. For a drawing status the server's
 * time is when it started drawing, not when this status began (api_v2.md §3),
 * so those say exactly that; a machine juice can't measure says "on", which
 * is the relay.
 */
export function statusSinceText(machine: Machine, now: number): string | null {
  if (machine.status_since === null) return null
  const lasted = durationText(now - Date.parse(machine.status_since))
  switch (machine.status) {
    case 'unreachable':
      return `Not heard from for ${lasted}`
    case 'off':
      return `Off for ${lasted}`
    case 'no_draw':
      return `No draw for ${lasted}`
    case 'powered':
      // Without a meter (or a reading yet) juice saw the relay close, not a draw.
      return machine.activity_unknown_because === 'unmetered' || machine.activity_unknown_because === 'no_measurement'
        ? `On for ${lasted}`
        : `Drawing power for ${lasted}`
    case 'attract':
    case 'playing':
    case 'abandoned':
      return `Drawing power for ${lasted}`
    default: {
      const unknown: never = machine.status
      throw new Error(`unknown status: ${String(unknown)}`)
    }
  }
}

/**
 * Why juice can't say what a powered machine is doing, so "Powered" never reads
 * as a confident blank (status_vocabulary.md §2). Null for every other status:
 * Off, No draw and Unreachable already say why there is no activity.
 */
export function activityNote(machine: Machine): string | null {
  if (machine.status !== 'powered') return null
  const reason = machine.activity_unknown_because
  switch (reason) {
    case 'uncalibrated':
      return 'Uncalibrated: play time not measurable'
    case 'unmetered':
      return 'No meter: play time not measurable'
    case 'no_measurement':
      return 'No reading yet'
    // Not reasons a powered machine has; the status already covers them.
    case 'not_drawing':
    case 'unreachable':
    case null:
      return null
    default: {
      const unknown: never = reason
      throw new Error(`unknown reason: ${String(unknown)}`)
    }
  }
}

/** The draw now. No measurement is not zero, so it says so. */
export function drawText(watts: number | null): string {
  return watts === null ? 'Not measured' : `${Math.round(watts)} W`
}

/** The asset tag, and the year when FlipFix has one. */
export function identityText(machine: Machine): string {
  return machine.year === null ? machine.asset_id : `${machine.asset_id} · ${machine.year}`
}

/** Where it is plugged in. Only signed-in people are sent this; null for a visitor. */
export function wiringText(machine: Machine): string | null {
  if (machine.strip === undefined) return null
  return machine.outlet == null ? `Strip ${machine.strip}` : `Strip ${machine.strip} · outlet ${machine.outlet}`
}

/**
 * Why a machine's page has no machine to show: no machine has that asset tag,
 * two outlets are labelled with it (a Kasa label typo, fixed at the strip),
 * or juice could not be read at all.
 */
type MachineLoadProblem = 'no_such_machine' | 'two_outlets' | 'failed'

export function machineLoadProblem(error: unknown): MachineLoadProblem {
  if (error instanceof ApiError && error.code === 'unknown_machine') return 'no_such_machine'
  if (error instanceof ApiError && error.code === 'ambiguous_assignment') return 'two_outlets'
  return 'failed'
}

/**
 * Two outlets carry this asset tag. Someone signed in can fix the label; a
 * visitor is only told what is wrong.
 */
export function twoOutletsText(assetId: string, signedIn: boolean): string {
  return signedIn
    ? `Two outlets are labelled ${assetId}. Fix the Kasa label so only one is.`
    : 'juice can’t tell which outlet this machine is on right now.'
}
