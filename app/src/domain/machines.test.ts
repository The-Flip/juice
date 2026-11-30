import { describe, expect, it } from 'vitest'
import type { Machine } from '@/api/schema'
import { lockLabel, machineCount, machinesByName, sortName } from './machines'

function machine(name: string, asset_id = name): Machine {
  return {
    asset_id,
    name,
    year: null,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 50,
    status_since: null,
    lock_mode: null,
    pending_command: null,
  }
}

describe('sortName', () => {
  it('drops a leading article, as FlipFix does', () => {
    expect(sortName('The Addams Family')).toBe('Addams Family')
    expect(sortName('A Bug’s Life')).toBe('Bug’s Life')
    expect(sortName('An American Tail')).toBe('American Tail')
    expect(sortName('the getaway')).toBe('getaway')
  })

  it('keeps an article that is the start of a word, or the whole name', () => {
    expect(sortName('Theatre of Magic')).toBe('Theatre of Magic')
    expect(sortName('Asteroids')).toBe('Asteroids')
    expect(sortName('The')).toBe('The')
  })
})

describe('machinesByName', () => {
  it('sorts A–Z on the name without its article, ignoring case', () => {
    const sorted = machinesByName([
      machine('Theatre of Magic'),
      machine('attack from Mars'),
      machine('The Addams Family'),
      machine('Asteroids'),
    ])
    expect(sorted.map((m) => m.name)).toEqual(['The Addams Family', 'Asteroids', 'attack from Mars', 'Theatre of Magic'])
  })

  it('breaks a tie on the asset tag, so the order never shuffles', () => {
    const sorted = machinesByName([machine('Godzilla', 'M0031'), machine('Godzilla', 'M0016')])
    expect(sorted.map((m) => m.asset_id)).toEqual(['M0016', 'M0031'])
  })

  it('leaves the list it was given alone', () => {
    const given = [machine('B'), machine('A')]
    machinesByName(given)
    expect(given.map((m) => m.name)).toEqual(['B', 'A'])
  })
})

describe('lockLabel', () => {
  it('names the direction a lock holds, and nothing when unlocked', () => {
    expect(lockLabel('on')).toBe('Locked on')
    expect(lockLabel('off')).toBe('Locked off')
    expect(lockLabel(null)).toBeNull()
  })
})

describe('machineCount', () => {
  it('counts in words', () => {
    expect(machineCount(0)).toBe('No machines')
    expect(machineCount(1)).toBe('1 machine')
    expect(machineCount(31)).toBe('31 machines')
  })
})
