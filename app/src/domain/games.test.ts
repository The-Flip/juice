import { describe, expect, it } from 'vitest'
import { ApiError } from '@/api/client'
import type { Game } from '@/domain/games'
import {
  activityNote,
  drawText,
  identityText,
  lockLabel,
  gamePath,
  gameLoadProblem,
  twoOutletsText,
  gameCount,
  gamesByName,
  gamesSorted,
  gameSortFrom,
  sortLabel,
  sortName,
  statusSinceText,
  whereItIsPluggedIn,
} from './games'

function game(name: string, asset_id = name): Game {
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
    lock_message: null,
    locked_since: null,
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

describe('gamesByName', () => {
  it('sorts A–Z on the name without its article, ignoring case', () => {
    const sorted = gamesByName([
      game('Theatre of Magic'),
      game('attack from Mars'),
      game('The Addams Family'),
      game('Asteroids'),
    ])
    expect(sorted.map((m) => m.name)).toEqual(['The Addams Family', 'Asteroids', 'attack from Mars', 'Theatre of Magic'])
  })

  it('breaks a tie on the asset tag, so the order never shuffles', () => {
    const sorted = gamesByName([game('Godzilla', 'M0031'), game('Godzilla', 'M0016')])
    expect(sorted.map((m) => m.asset_id)).toEqual(['M0016', 'M0031'])
  })

  it('leaves the list it was given alone', () => {
    const given = [game('B'), game('A')]
    gamesByName(given)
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

describe('gameCount', () => {
  it('counts in words', () => {
    expect(gameCount(0)).toBe('No games')
    expect(gameCount(1)).toBe('1 game')
    expect(gameCount(31)).toBe('31 games')
  })
})

describe('statusSinceText', () => {
  const now = Date.parse('2026-11-30T12:30:00+00:00')
  const since = (status: Game['status']) =>
    statusSinceText({ ...game('Comet'), status, status_since: '2026-11-30T12:18:00+00:00' }, now)

  it('says how long a game has been off, drawing nothing, or out of reach', () => {
    expect(since('off')).toBe('Off for 12 min')
    expect(since('no_draw')).toBe('No draw for 12 min')
    expect(since('unreachable')).toBe('Not heard from for 12 min')
  })

  it('says how long a drawing game has drawn, which is all the time means for those statuses', () => {
    for (const status of ['powered', 'attract', 'playing', 'abandoned'] as const) {
      expect(since(status)).toBe('Drawing power for 12 min')
    }
  })

  it('says "on" for a game juice can’t measure: the time is when its relay closed', () => {
    const powered = { ...game('No Good Gofers'), status: 'powered', activity: null, status_since: '2026-11-30T12:18:00+00:00' } as const
    expect(statusSinceText({ ...powered, activity_unknown_because: 'unmetered' }, now)).toBe('On for 12 min')
    expect(statusSinceText({ ...powered, activity_unknown_because: 'no_measurement' }, now)).toBe('On for 12 min')
    expect(statusSinceText({ ...powered, activity_unknown_because: 'uncalibrated' }, now)).toBe('Drawing power for 12 min')
  })

  it('reads the server’s fractional seconds', () => {
    const m = { ...game('Blackout'), status: 'no_draw' as const, status_since: '2026-11-30T12:11:23.819676+00:00' }
    expect(statusSinceText(m, now)).toBe('No draw for 18 min')
  })

  it('says nothing when juice doesn’t know since when', () => {
    expect(statusSinceText({ ...game('Comet'), status_since: null }, now)).toBeNull()
  })
})

describe('activityNote', () => {
  it('says why juice cannot tell what a powered game is doing', () => {
    const powered = { ...game('Junk Yard'), status: 'powered', activity: null } as const
    expect(activityNote({ ...powered, activity_unknown_because: 'uncalibrated' })).toBe('Uncalibrated: play time not measurable')
    expect(activityNote({ ...powered, activity_unknown_because: 'unmetered' })).toBe('No meter: play time not measurable')
    expect(activityNote({ ...powered, activity_unknown_because: 'no_measurement' })).toBe('No reading yet')
  })

  it('adds nothing when the status already says it', () => {
    expect(activityNote(game('Godzilla'))).toBeNull()
    expect(activityNote({ ...game('Junk Yard'), status: 'off', activity: null, activity_unknown_because: 'not_drawing' })).toBeNull()
    expect(
      activityNote({ ...game('Twilight Zone'), status: 'unreachable', activity: null, activity_unknown_because: 'unreachable' }),
    ).toBeNull()
  })
})

describe('drawText', () => {
  it('gives whole watts, and says so when there is no measurement: that is not zero', () => {
    expect(drawText(112.4)).toBe('112 W')
    expect(drawText(0)).toBe('0 W')
    expect(drawText(null)).toBe('Not measured')
  })
})

describe('identityText', () => {
  it('gives the asset tag, and the year when FlipFix has one', () => {
    expect(identityText({ ...game('Twilight Zone', 'M0010'), year: 1993 })).toBe('M0010 · 1993')
    expect(identityText(game('Comet', 'M0003'))).toBe('M0003')
  })
})

describe('whereItIsPluggedIn', () => {
  it('names the strip and outlet, for someone signed in, and leads to the strip', () => {
    expect(whereItIsPluggedIn({ ...game('Comet'), strip: 'Row 1', device_id: 'D1', outlet: 3 })).toEqual({ text: 'Strip Row 1 · outlet 3', path: '/outlets/D1' })
    expect(whereItIsPluggedIn({ ...game('Comet'), strip: 'Row 1', device_id: 'D1', outlet: null })).toEqual({ text: 'Strip Row 1', path: '/outlets/D1' })
  })

  it('is nothing for a visitor, who isn’t sent the wiring', () => {
    expect(whereItIsPluggedIn(game('Comet'))).toBeNull()
  })
})

describe('gameLoadProblem', () => {
  it('tells an unknown asset tag and a mislabelled outlet from a failure to load', () => {
    expect(gameLoadProblem(new ApiError(404, 'unknown_machine', 'no machine'))).toBe('no_such_game')
    expect(gameLoadProblem(new ApiError(409, 'ambiguous_assignment', 'two outlets'))).toBe('two_outlets')
    expect(gameLoadProblem(new ApiError(500, 'internal', 'boom'))).toBe('failed')
    expect(gameLoadProblem(new TypeError('Failed to fetch'))).toBe('failed')
  })
})

describe('twoOutletsText', () => {
  it('tells someone signed in what to fix, and a visitor only what is wrong', () => {
    expect(twoOutletsText('M0021', true)).toBe('Two outlets are labelled M0021. Fix the Kasa label so only one is.')
    expect(twoOutletsText('M0021', false)).toBe('juice can’t tell which outlet this game is on right now.')
  })
})

describe('gamePath', () => {
  it('addresses a game by its asset tag', () => {
    expect(gamePath('M0021')).toBe('/m/M0021')
    expect(gamePath('M 1/2')).toBe('/m/M%201%2F2')
  })
})

describe('gamesSorted', () => {
  const at = (name: string, status: Game['status'], year: number | null = null): Game => ({ ...game(name), status, year })
  const names = (list: readonly Game[]) => list.map((m) => m.name)
  const asIs = (m: Game) => m.status

  it('A–Z is by name, as the list always was', () => {
    expect(names(gamesSorted([at('Comet', 'off'), at('The Addams Family', 'off')], 'name', asIs))).toEqual([
      'The Addams Family',
      'Comet',
    ])
  })

  it('by status puts trouble first and Off last, A–Z within each', () => {
    const floor = [
      at('Whirlwind', 'off'),
      at('Gorgar', 'powered'),
      at('Comet', 'attract'),
      at('Funhouse', 'playing'),
      at('Blackout', 'no_draw'),
      at('Monopoly', 'abandoned'),
      at('Cyclone', 'unreachable'),
      at('Asteroids', 'unreachable'),
      at('Black Knight', 'off'),
    ]
    expect(names(gamesSorted(floor, 'status', asIs))).toEqual([
      'Asteroids',
      'Cyclone',
      'Monopoly',
      'Blackout',
      'Funhouse',
      'Comet',
      'Gorgar',
      'Black Knight',
      'Whirlwind',
    ])
  })

  it('by status reads each game’s status as it is now, not as the list was read', () => {
    const live: Record<string, Game['status']> = { Comet: 'unreachable' }
    const floor = [at('Asteroids', 'abandoned'), at('Comet', 'off')]
    expect(names(gamesSorted(floor, 'status', (m) => live[m.name] ?? m.status))).toEqual(['Comet', 'Asteroids'])
  })

  it('by year is oldest first, A–Z within a year, and a game with no year last', () => {
    const floor = [at('Pokemon', 'off'), at('Blackout', 'off', 1980), at('Asteroids', 'off', 1979), at('Black Knight', 'off', 1980)]
    expect(names(gamesSorted(floor, 'year', asIs))).toEqual(['Asteroids', 'Black Knight', 'Blackout', 'Pokemon'])
  })
})

describe('gameSortFrom', () => {
  it('reads the sort from the address, A–Z for anything else', () => {
    expect(gameSortFrom('status')).toBe('status')
    expect(gameSortFrom('year')).toBe('year')
    expect(gameSortFrom(null)).toBe('name')
    expect(gameSortFrom('colour')).toBe('name')
  })

  it('has a label for each', () => {
    expect([sortLabel('name'), sortLabel('status'), sortLabel('year')]).toEqual(['A–Z', 'Status', 'Year'])
  })
})
