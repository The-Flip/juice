// Needs attention (IA §3 item 2): what on the floor wants a person, above
// the map, only when there is any. Plain functions over what the app holds.
import type { Machine, Unreachable } from '@/api/schema'
import { currentCommand, hasEnded, type Heard } from './commands'
import type { LiveMachines } from './stream'
import { withLive } from './stream'

/** Abandoned first: someone walked away from a game still running. Then a game drawing nothing. */
const ORDER = { abandoned: 0, no_draw: 1 } as const

/**
 * The games that need someone, by asset tag: abandoned, then drawing nothing,
 * each longest first. By their live status, as the tiles show it. A game
 * being switched is left out: one five seconds into a reboot draws nothing,
 * as it should (api_v2.md §4 `problems`, the same filter).
 */
export function gamesNeedingAttention(
  machines: readonly Machine[],
  live: LiveMachines,
  commands: Readonly<Record<string, Heard>>,
  readAt: number,
): string[] {
  return machines
    .map((read) => withLive(read, live[read.asset_id]))
    .filter((machine) => {
      if (machine.status !== 'abandoned' && machine.status !== 'no_draw') return false
      const command = currentCommand(machine, readAt, commands[machine.asset_id] ?? null)
      return !command || hasEnded(command.phase)
    })
    .sort((a, b) => order(a) - order(b) || since(a) - since(b))
    .map((machine) => machine.asset_id)
}

function order(machine: Machine): number {
  return machine.status === 'abandoned' || machine.status === 'no_draw' ? ORDER[machine.status] : 2
}

function since(machine: Machine): number {
  return machine.status_since === null ? Infinity : Date.parse(machine.status_since)
}

/**
 * What a row says about something juice can't reach, briefly, for the people
 * who act on it (the map shows which games are dark): a strip by its name, or
 * the collector once, rather than a strip at a time, since the strips are
 * then fine. With how many games it darkens.
 */
export function unreachableText(entry: Unreachable): { title: string; detail: string } {
  const games = entry.affects.length === 1 ? '1 game' : `${entry.affects.length} games`
  switch (entry.kind) {
    case 'unreachable_device':
      return { title: `Can’t reach ${entry.name}`, detail: games }
    // The collector is juice's own part, not a word the front desk knows: say what it means for them.
    case 'collector_offline':
      return { title: 'Can’t reach any strips', detail: games }
    case 'collector_silent':
      return { title: 'Catching up on readings', detail: 'Floor not updating' }
    default: {
      const unknown: never = entry.kind
      throw new Error(`unknown unreachable kind: ${String(unknown)}`)
    }
  }
}
