import { describe, expect, it } from 'vitest'
import type { Machine } from '@/api/schema'
import { backToMachines, machinesListPath, machinesMatching, nothingMatches, searchSummary, theOnlyMatch } from './search'

function machine(asset_id: string, name: string): Machine {
  return {
    asset_id,
    name,
    year: null,
    status: 'off',
    activity: null,
    activity_unknown_because: null,
    relay: 'off',
    draw_watts: 0,
    status_since: null,
    lock_mode: null,
    pending_command: null,
  }
}

const floor = [
  machine('M0008', 'The Addams Family'),
  machine('M0011', 'Attack From Mars'),
  machine('M0021', 'Whirlwind'),
  machine('M0024', 'Ms. Pac-Man (Arcade)'),
  machine('M0028', 'Pokémon (Premium)'),
  machine('M0006', 'Revenge From Mars'),
]
const names = (query: string) => machinesMatching(floor, query).map((m) => m.name)

describe('machinesMatching', () => {
  it('finds every machine for a blank search, in the order given', () => {
    expect(names('')).toEqual(floor.map((m) => m.name))
    expect(names('   ')).toEqual(floor.map((m) => m.name))
  })

  it('finds a name from part of it, whatever the capitals', () => {
    expect(names('ADDAMS')).toEqual(['The Addams Family'])
    expect(names('mars')).toEqual(['Attack From Mars', 'Revenge From Mars'])
  })

  it('needs every word, in any order', () => {
    expect(names('fam add')).toEqual(['The Addams Family'])
    expect(names('mars revenge')).toEqual(['Revenge From Mars'])
    expect(names('mars family')).toEqual([])
  })

  it('ignores accents and punctuation', () => {
    expect(names('pokemon')).toEqual(['Pokémon (Premium)'])
    expect(names('ms pacman')).toEqual(['Ms. Pac-Man (Arcade)'])
    expect(names('pac-man')).toEqual(['Ms. Pac-Man (Arcade)'])
  })

  it('finds a machine by its asset tag, with or without the leading zeros', () => {
    expect(names('M0021')).toEqual(['Whirlwind'])
    expect(names('m21')).toEqual(['Whirlwind'])
    expect(names('0021')).toEqual(['Whirlwind'])
  })

  it('takes a tag without its zeros as the whole tag, not part of one', () => {
    const tags = [machine('M0021', 'Whirlwind'), machine('M0210', 'Later'), machine('M0002', 'Cyclone')]
    expect(machinesMatching(tags, 'm21').map((m) => m.name)).toEqual(['Whirlwind'])
    expect(machinesMatching(tags, 'm2').map((m) => m.name)).toEqual(['Cyclone'])
  })
})

describe('theOnlyMatch', () => {
  it('is the one machine a search found', () => {
    expect(theOnlyMatch('whirl', machinesMatching(floor, 'whirl'))?.asset_id).toBe('M0021')
  })

  it('is nothing for several matches, none, or a blank search of one machine', () => {
    expect(theOnlyMatch('mars', machinesMatching(floor, 'mars'))).toBeNull()
    expect(theOnlyMatch('xyzzy', [])).toBeNull()
    expect(theOnlyMatch(' ', [machine('M0021', 'Whirlwind')])).toBeNull()
  })
})

describe('nothingMatches', () => {
  it('is a search that found nothing, never a blank one', () => {
    expect(nothingMatches('xyzzy', [])).toBe(true)
    expect(nothingMatches('mars', machinesMatching(floor, 'mars'))).toBe(false)
    expect(nothingMatches('', [])).toBe(false)
  })
})

describe('searchSummary', () => {
  it('counts every machine when nothing is searched for', () => {
    expect(searchSummary('', 31, 31)).toBe('31 games')
    expect(searchSummary('  ', 31, 31)).toBe('31 games')
  })

  it('says how many of all the machines match', () => {
    expect(searchSummary('mars', 2, 31)).toBe('2 of 31 games')
    expect(searchSummary('whirl', 1, 31)).toBe('1 of 31 games')
    expect(searchSummary('whirl', 1, 1)).toBe('1 of 1 game')
  })

  it('quotes what was searched for when nothing matches', () => {
    expect(searchSummary(' xyzzy ', 0, 31)).toBe('No game matches “xyzzy”.')
  })
})

describe('machinesListPath', () => {
  it('is the list with the search in its address, or the whole list', () => {
    expect(machinesListPath('fam add')).toBe('/games?q=fam+add')
    expect(machinesListPath(' ')).toBe('/games')
  })

  it('carries a sort other than A–Z', () => {
    expect(machinesListPath('arcade', 'year')).toBe('/games?q=arcade&sort=year')
    expect(machinesListPath('', 'status')).toBe('/games?sort=status')
    expect(machinesListPath('', 'name')).toBe('/games')
  })
})

describe('backToMachines', () => {
  it('goes back up to the list as it was left', () => {
    expect(backToMachines({ backTo: '/games?q=mars' })).toBe('/games?q=mars')
  })

  it('goes to the whole list when the list didn’t send you, or sent something else', () => {
    expect(backToMachines(null)).toBe('/games')
    expect(backToMachines({ typed: true })).toBe('/games')
    expect(backToMachines({ backTo: 'https://example.org/' })).toBe('/games')
    expect(backToMachines({ backTo: '/gamesx' })).toBe('/games')
    expect(backToMachines({ backTo: 42 })).toBe('/games')
  })
})
