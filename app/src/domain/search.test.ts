import { describe, expect, it } from 'vitest'
import type { Game } from '@/domain/games'
import { backToGames, gamesListPath, gamesMatching, nothingMatches, searchSummary, theOnlyMatch } from './search'

function game(asset_id: string, name: string): Game {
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
    lock_message: null,
    locked_since: null,
    pending_command: null,
  }
}

const floor = [
  game('M0008', 'The Addams Family'),
  game('M0011', 'Attack From Mars'),
  game('M0021', 'Whirlwind'),
  game('M0024', 'Ms. Pac-Man (Arcade)'),
  game('M0028', 'Pokémon (Premium)'),
  game('M0006', 'Revenge From Mars'),
]
const names = (query: string) => gamesMatching(floor, query).map((m) => m.name)

describe('gamesMatching', () => {
  it('finds every game for a blank search, in the order given', () => {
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

  it('finds a game by its asset tag, with or without the leading zeros', () => {
    expect(names('M0021')).toEqual(['Whirlwind'])
    expect(names('m21')).toEqual(['Whirlwind'])
    expect(names('0021')).toEqual(['Whirlwind'])
  })

  it('takes a tag without its zeros as the whole tag, not part of one', () => {
    const tags = [game('M0021', 'Whirlwind'), game('M0210', 'Later'), game('M0002', 'Cyclone')]
    expect(gamesMatching(tags, 'm21').map((m) => m.name)).toEqual(['Whirlwind'])
    expect(gamesMatching(tags, 'm2').map((m) => m.name)).toEqual(['Cyclone'])
  })
})

describe('theOnlyMatch', () => {
  it('is the one game a search found', () => {
    expect(theOnlyMatch('whirl', gamesMatching(floor, 'whirl'))?.asset_id).toBe('M0021')
  })

  it('is nothing for several matches, none, or a blank search of one game', () => {
    expect(theOnlyMatch('mars', gamesMatching(floor, 'mars'))).toBeNull()
    expect(theOnlyMatch('xyzzy', [])).toBeNull()
    expect(theOnlyMatch(' ', [game('M0021', 'Whirlwind')])).toBeNull()
  })
})

describe('nothingMatches', () => {
  it('is a search that found nothing, never a blank one', () => {
    expect(nothingMatches('xyzzy', [])).toBe(true)
    expect(nothingMatches('mars', gamesMatching(floor, 'mars'))).toBe(false)
    expect(nothingMatches('', [])).toBe(false)
  })
})

describe('searchSummary', () => {
  it('counts every game when nothing is searched for', () => {
    expect(searchSummary('', 31, 31)).toBe('31 games')
    expect(searchSummary('  ', 31, 31)).toBe('31 games')
  })

  it('says how many of all the games match', () => {
    expect(searchSummary('mars', 2, 31)).toBe('2 of 31 games')
    expect(searchSummary('whirl', 1, 31)).toBe('1 of 31 games')
    expect(searchSummary('whirl', 1, 1)).toBe('1 of 1 game')
  })

  it('quotes what was searched for when nothing matches', () => {
    expect(searchSummary(' xyzzy ', 0, 31)).toBe('No game matches “xyzzy”.')
  })
})

describe('gamesListPath', () => {
  it('is the list with the search in its address, or the whole list', () => {
    expect(gamesListPath('fam add')).toBe('/games?q=fam+add')
    expect(gamesListPath(' ')).toBe('/games')
  })

  it('carries a sort other than A–Z', () => {
    expect(gamesListPath('arcade', 'year')).toBe('/games?q=arcade&sort=year')
    expect(gamesListPath('', 'status')).toBe('/games?sort=status')
    expect(gamesListPath('', 'name')).toBe('/games')
  })
})

describe('backToGames', () => {
  it('goes back up to the list as it was left', () => {
    expect(backToGames({ backTo: '/games?q=mars' })).toBe('/games?q=mars')
  })

  it('goes to the whole list when the list didn’t send you, or sent something else', () => {
    expect(backToGames(null)).toBe('/games')
    expect(backToGames({ typed: true })).toBe('/games')
    expect(backToGames({ backTo: 'https://example.org/' })).toBe('/games')
    expect(backToGames({ backTo: '/gamesx' })).toBe('/games')
    expect(backToGames({ backTo: 42 })).toBe('/games')
  })
})
