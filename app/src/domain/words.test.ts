import { describe, expect, it } from 'vitest'
import { count } from './words'

describe('count', () => {
  it('says how many, with the word for one or for more', () => {
    expect(count(1, 'game')).toBe('1 game')
    expect(count(31, 'game')).toBe('31 games')
    expect(count(0, 'game')).toBe('0 games')
    expect(count(2, 'empty outlet')).toBe('2 empty outlets')
  })
})
