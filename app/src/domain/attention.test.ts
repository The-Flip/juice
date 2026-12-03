import { describe, expect, it } from 'vitest'
import type { Machine, TickMachine, Unreachable } from '@/api/schema'
import type { Heard } from './commands'
import { gamesNeedingAttention, unreachableText } from './attention'

function machine(fields: Partial<Machine> & Pick<Machine, 'asset_id'>): Machine {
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
    pending_command: null,
    ...fields,
  }
}

const NOW = Date.parse('2026-12-02T12:00:00Z')
const minutesAgo = (minutes: number) => new Date(NOW - minutes * 60_000).toISOString()

describe('gamesNeedingAttention', () => {
  it('is the abandoned games, then the ones drawing nothing, each longest first', () => {
    const machines = [
      machine({ asset_id: 'A', status: 'no_draw', status_since: minutesAgo(5) }),
      machine({ asset_id: 'B', status: 'abandoned', status_since: minutesAgo(3) }),
      machine({ asset_id: 'C', status: 'playing' }),
      machine({ asset_id: 'D', status: 'abandoned', status_since: minutesAgo(30) }),
      machine({ asset_id: 'E', status: 'no_draw', status_since: minutesAgo(50) }),
      machine({ asset_id: 'F', status: 'unreachable' }),
    ]
    expect(gamesNeedingAttention(machines, {}, {}, NOW)).toEqual(['D', 'B', 'E', 'A'])
  })

  it('goes by the live status, not the read', () => {
    const live: Record<string, TickMachine> = {
      A: { asset_id: 'A', status: 'abandoned', activity: 'abandoned', activity_unknown_because: null, status_since: minutesAgo(1), relay: 'on', draw_watts: 120 },
      B: { asset_id: 'B', status: 'playing', activity: 'playing', activity_unknown_because: null, status_since: minutesAgo(1), relay: 'on', draw_watts: 200 },
    }
    const machines = [machine({ asset_id: 'A' }), machine({ asset_id: 'B', status: 'no_draw' })]
    expect(gamesNeedingAttention(machines, live, {}, NOW)).toEqual(['A'])
  })

  it('leaves out a game being switched: one five seconds into a reboot draws nothing, as it should', () => {
    const switching: Heard = {
      seen: 'command',
      command: { command_id: 'c1', kind: 'reboot', phase: 'accepted', attempt: 1, actor: null, error: null, heardAt: NOW },
    }
    const machines = [machine({ asset_id: 'A', status: 'no_draw' }), machine({ asset_id: 'B', status: 'no_draw' })]
    expect(gamesNeedingAttention(machines, {}, { A: switching }, NOW - 1_000)).toEqual(['B'])
  })

  it('lists one again once its command has ended and it still needs attention', () => {
    const ended: Heard = {
      seen: 'command',
      command: { command_id: 'c1', kind: 'reboot', phase: 'failed', attempt: 1, actor: null, error: 'x', heardAt: NOW },
    }
    expect(gamesNeedingAttention([machine({ asset_id: 'A', status: 'no_draw' })], {}, { A: ended }, NOW - 1_000)).toEqual(['A'])
  })

  it('is empty on a floor where all is well', () => {
    expect(gamesNeedingAttention([machine({ asset_id: 'A' })], {}, {}, NOW)).toEqual([])
  })
})

describe('unreachableText', () => {
  // Short, for the people who act on it: the map shows which games are dark.
  it('names a strip and how many games it darkens', () => {
    const strip: Unreachable = { device_id: 'D1', name: 'Row 2', kind: 'unreachable_device', since: minutesAgo(10), affects: ['M1', 'M2', 'M9'] }
    expect(unreachableText(strip)).toEqual({ title: 'Can’t reach Row 2', detail: '3 games' })
  })

  it('counts one game as one', () => {
    const strip: Unreachable = { device_id: 'D1', name: 'Row 2', kind: 'unreachable_device', since: null, affects: ['M1'] }
    expect(unreachableText(strip)).toEqual({ title: 'Can’t reach Row 2', detail: '1 game' })
  })

  it('says a lost collector once, rather than a strip at a time, in words the front desk knows', () => {
    const lost: Unreachable = { device_id: null, name: 'tap collector', kind: 'collector_offline', since: minutesAgo(3), affects: ['M1', 'M2'] }
    expect(unreachableText(lost)).toEqual({ title: 'Can’t reach any strips', detail: '2 games' })
  })

  it('says a collector catching up leaves the floor behind', () => {
    const silent: Unreachable = { device_id: null, name: 'tap collector', kind: 'collector_silent', since: null, affects: [] }
    expect(unreachableText(silent)).toEqual({ title: 'Catching up on readings', detail: 'Floor not updating' })
  })
})
