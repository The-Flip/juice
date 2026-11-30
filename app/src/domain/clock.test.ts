import { describe, expect, it } from 'vitest'
import { asOfText } from './clock'

describe('asOfText', () => {
  it('says when a snapshot was read, as a clock time', () => {
    const at = new Date(2026, 10, 30, 14, 5).getTime()
    expect(asOfText(at)).toBe('As of 2:05 PM')
  })
})
