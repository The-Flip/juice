import { describe, expect, it } from 'vitest'
import { openedHere } from './useOpenGame'

describe('openedHere', () => {
  it('is true for a sheet the hub opened, which closing goes back from', () => {
    expect(openedHere({ sheet: 'opened' })).toBe(true)
  })

  it('is false for an address that arrived with the sheet open: a link, or a reload', () => {
    expect(openedHere(null)).toBe(false)
    expect(openedHere({ backTo: '/games' })).toBe(false)
    expect(openedHere('opened')).toBe(false)
  })
})
