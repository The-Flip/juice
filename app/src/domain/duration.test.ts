import { describe, expect, it } from 'vitest'
import { durationText } from './duration'

const SECOND = 1000
const MINUTE = 60 * SECOND
const HOUR = 60 * MINUTE
const DAY = 24 * HOUR

describe('durationText', () => {
  it('says under a minute rather than counting seconds the page only redraws each minute', () => {
    expect(durationText(0)).toBe('under a minute')
    expect(durationText(59 * SECOND)).toBe('under a minute')
  })

  it('counts whole minutes under an hour', () => {
    expect(durationText(MINUTE)).toBe('1 min')
    expect(durationText(12 * MINUTE + 59 * SECOND)).toBe('12 min')
  })

  it('counts hours and minutes under a day, leaving out zero minutes', () => {
    expect(durationText(3 * HOUR + 10 * MINUTE)).toBe('3 h 10 min')
    expect(durationText(2 * HOUR)).toBe('2 h')
  })

  it('counts days and hours from a day, leaving out zero hours', () => {
    expect(durationText(2 * DAY + 4 * HOUR + 30 * MINUTE)).toBe('2 d 4 h')
    expect(durationText(3 * DAY)).toBe('3 d')
  })

  it('treats a time in the future (a clock a little ahead of juice’s) as just now', () => {
    expect(durationText(-5 * SECOND)).toBe('under a minute')
  })
})
