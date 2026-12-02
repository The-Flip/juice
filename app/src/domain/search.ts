// Finding a machine on Machines (IA §1, §4): by name or asset tag, as the
// front desk types it, quickly and roughly.
import type { Machine } from '@/api/schema'
import { machineCount, type MachineSort } from './machines'

/** Lower case, no accents, no punctuation: "Ms. Pac-Man" → "ms pacman". */
function plain(text: string): string {
  return text
    .normalize('NFD')
    .replace(/\p{M}/gu, '')
    .replace(/[^\p{L}\p{N}\s]/gu, '')
    .toLowerCase()
}

/** Whether `word` is in the machine's name or tag, or is its tag without the zeros ("m21" for M0021, and only M0021). */
function findsIt(machine: Machine, word: string): boolean {
  const tag = machine.asset_id.toLowerCase()
  return plain(machine.name).includes(word) || tag.includes(word) || tag.replace(/^([a-z]+)0+(?=\d)/, '$1') === word
}

/** The machines with every word of `query` somewhere in their name or tag, in the order given. */
export function machinesMatching(machines: readonly Machine[], query: string): readonly Machine[] {
  const words = plain(query).split(/\s+/).filter(Boolean)
  if (words.length === 0) return machines
  return machines.filter((machine) => words.every((word) => findsIt(machine, word)))
}

/** Whether `query` asks for anything: a blank one shows every machine. */
function isSearching(query: string): boolean {
  return query.trim() !== ''
}

/** The machine a search found, when it found exactly one: Enter opens it. */
export function theOnlyMatch(query: string, matching: readonly Machine[]): Machine | null {
  return isSearching(query) && matching.length === 1 ? (matching[0] ?? null) : null
}

/** Whether a search found nothing (a blank one finds every machine). */
export function nothingMatches(query: string, matching: readonly Machine[]): boolean {
  return isSearching(query) && matching.length === 0
}

/** The line under the search field: "31 machines", "2 of 31 machines", or that nothing matched. */
export function searchSummary(query: string, shown: number, total: number): string {
  if (!isSearching(query)) return machineCount(total)
  if (shown === 0) return `No machine matches “${query.trim()}”.`
  return `${shown} of ${total} ${total === 1 ? 'machine' : 'machines'}`
}

/** The Machines list showing `query`, sorted by `sort`: where a machine's page goes back up to. */
export function machinesListPath(query: string, sort: MachineSort = 'name'): string {
  const params = new URLSearchParams()
  if (isSearching(query)) params.set('q', query)
  if (sort !== 'name') params.set('sort', sort)
  return params.size ? `/machines?${params}` : '/machines'
}

/**
 * Where a machine's page goes back up to: the list as it was left, when the
 * list sent you there (its address in the navigation's state), or else the
 * whole list. Only ever the Machines list: the state is the browser's to keep.
 */
export function backToMachines(state: unknown): string {
  if (typeof state === 'object' && state !== null && 'backTo' in state) {
    const backTo = state.backTo
    if (typeof backTo === 'string' && /^\/machines(\?|$)/.test(backTo)) return backTo
  }
  return '/machines'
}
