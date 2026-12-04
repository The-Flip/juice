import { describe, expect, it } from 'vitest'
import type { TickMachine } from '@/api/schema'
import type { Game } from '@/domain/games'
import type { Heard } from './commands'
import { floorCounts } from './counts'

function game(fields: Partial<Game> & Pick<Game, 'asset_id'>): Game {
  return {
    name: `Game ${fields.asset_id}`,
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
    ...fields,
  }
}

const NOW = Date.parse('2026-12-03T12:00:00Z')

describe('floorCounts', () => {
  it('counts juice’s games: how many are on, playing, and need someone', () => {
    const games = [
      game({ asset_id: 'A', status: 'playing', activity: 'playing' }),
      game({ asset_id: 'B', status: 'attract' }),
      game({ asset_id: 'C', status: 'abandoned', activity: 'abandoned' }),
      game({ asset_id: 'D', status: 'no_draw', activity: null }),
      game({ asset_id: 'E', status: 'off', relay: 'off', draw_watts: 0 }),
    ]
    expect(floorCounts(games, {}, {}, NOW)).toEqual({ on: 4, playing: 1, problems: 2, unreachable: 0 })
  })

  it('goes by the live status and relay, as the tiles do', () => {
    const live: Record<string, TickMachine> = {
      A: { asset_id: 'A', status: 'off', activity: null, activity_unknown_because: null, status_since: null, relay: 'off', draw_watts: 0 },
    }
    expect(floorCounts([game({ asset_id: 'A', status: 'playing' })], live, {}, NOW)).toMatchObject({ on: 0, playing: 0 })
  })

  it('counts a game it can’t reach as unreachable, not as on: nothing about its relay is known', () => {
    const games = [game({ asset_id: 'A', status: 'unreachable', relay: null, draw_watts: null })]
    expect(floorCounts(games, {}, {}, NOW)).toEqual({ on: 0, playing: 0, problems: 0, unreachable: 1 })
  })

  it('leaves a game being switched out of the problems, as Needs attention does', () => {
    const switching: Heard = {
      seen: 'command',
      command: { command_id: 'c1', kind: 'reboot', phase: 'accepted', attempt: 1, actor: null, error: null, heardAt: NOW },
    }
    const games = [game({ asset_id: 'A', status: 'no_draw' })]
    expect(floorCounts(games, {}, { A: switching }, NOW - 1_000)).toMatchObject({ problems: 0 })
  })
})
