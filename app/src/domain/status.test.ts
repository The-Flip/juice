import { describe, expect, it } from 'vitest'
import { STATUSES, statusColour, statusLabel } from './status'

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
