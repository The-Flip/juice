// A machine's status: one label and one colour each, the same on every screen
// (status_vocabulary.md §2). The server derives the status; nothing here does.
import type { Machine } from '@/api/schema'

export type Status = Machine['status']

/** Every status, from "we know nothing" to "a game nobody is playing". */
export const STATUSES: readonly Status[] = ['unreachable', 'off', 'no_draw', 'powered', 'attract', 'playing', 'abandoned']

export function statusLabel(status: Status): string {
  switch (status) {
    case 'unreachable':
      return 'Unreachable'
    case 'off':
      return 'Off'
    case 'no_draw':
      return 'No draw'
    case 'powered':
      return 'Powered'
    case 'attract':
      return 'Attract'
    case 'playing':
      return 'Playing'
    case 'abandoned':
      return 'Abandoned'
    default:
      return unknownStatus(status)
  }
}

/**
 * The status's colour, as a CSS value from the theme (`src/index.css`).
 * Powered and Attract share one: both are the normal case, and only the label
 * says whether juice could tell what the machine is doing.
 */
export function statusColour(status: Status): string {
  switch (status) {
    case 'unreachable':
      return 'var(--status-unreachable)'
    case 'off':
      return 'var(--status-off)'
    case 'no_draw':
      return 'var(--status-no-draw)'
    case 'powered':
    case 'attract':
      return 'var(--status-normal)'
    case 'playing':
      return 'var(--status-playing)'
    case 'abandoned':
      return 'var(--status-abandoned)'
    default:
      return unknownStatus(status)
  }
}

/**
 * The colour of text on a status's colour, as on a floor map tile: light on
 * Off, the one dark status colour, and dark on the rest. White on the normal
 * blue would fall short of the contrast the dim floor needs.
 */
export function statusTextColour(status: Status): string {
  switch (status) {
    case 'off':
      return 'var(--primary-foreground)'
    case 'unreachable':
    case 'no_draw':
    case 'powered':
    case 'attract':
    case 'playing':
    case 'abandoned':
      return 'var(--foreground)'
    default:
      return unknownStatus(status)
  }
}

function unknownStatus(status: never): never {
  throw new Error(`unknown status: ${String(status)}`)
}
