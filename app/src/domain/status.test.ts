import { describe, expect, it } from 'vitest'
import { byTrouble, STATUSES, statusColour, statusLabel, statusTextColour } from './status'

describe('statusLabel', () => {
  it('names each status as status_vocabulary.md does', () => {
    expect(STATUSES.map(statusLabel)).toEqual([
      'Unreachable',
      'Off',
      'No draw',
      'Powered',
      'Attract',
      'Playing',
      'Abandoned',
    ])
  })
})

describe('statusColour', () => {
  it('gives Powered and Attract one colour: both are the normal case', () => {
    expect(statusColour('powered')).toBe(statusColour('attract'))
  })

  it('gives every other status a colour of its own', () => {
    const colours = STATUSES.filter((s) => s !== 'attract').map(statusColour)
    expect(new Set(colours).size).toBe(colours.length)
  })
})

describe('statusTextColour', () => {
  // Measured against the theme: dark text on Unreachable's grey is 11:1, on
  // the normal blue 4.7:1 (white there would be 4.0, under AA); white on Off
  // is 17:1. Every other status colour takes dark text at 8:1 or more.
  it('is light on Off, the one dark status colour', () => {
    expect(statusTextColour('off')).toBe('var(--primary-foreground)')
  })

  it('is dark on every other status', () => {
    for (const status of STATUSES.filter((s) => s !== 'off')) {
      expect(statusTextColour(status)).toBe('var(--foreground)')
    }
  })
})

describe('byTrouble', () => {
  it('puts trouble first, then what is in use, then on, then off: what the front desk looks for', () => {
    expect([...STATUSES].sort(byTrouble)).toEqual(['unreachable', 'abandoned', 'no_draw', 'playing', 'attract', 'powered', 'off'])
  })
})
