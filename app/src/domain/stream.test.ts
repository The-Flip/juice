import { describe, expect, it } from 'vitest'
import type { ReadingTick, StreamFrame, TickMachine } from '@/api/schema'
import type { Game } from '@/domain/games'
import { applyTick, follow, gamesNow, NEW_LINK, reconnectDelay, resyncDelay, withLive } from './stream'

const hello = (seq: number, epoch = 'e1'): StreamFrame => ({ type: 'hello', seq, epoch, current_operation: null, current_relabel: null, infrastructure: [] })
const resync = (seq: number): StreamFrame => ({ type: 'resync_required', seq })

function tickGame(fields: Partial<TickMachine> = {}): TickMachine {
  return {
    asset_id: 'M0021',
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    status_since: '2026-11-30T12:00:00+00:00',
    relay: 'on',
    draw_watts: 100,
    ...fields,
  }
}
const tick = (seq: number, games: TickMachine[] = [tickGame()]): ReadingTick => ({ type: 'reading_tick', seq, machines: games })

describe('follow: the stream contract (api_v2.md §5)', () => {
  it('needs nothing re-read on a first hello, then frames in order', () => {
    let step = follow(NEW_LINK, hello(1))
    expect(step.resync).toBe(false)
    step = follow(step.link, tick(2))
    expect(step.resync).toBe(false)
    step = follow(step.link, tick(3))
    expect(step.resync).toBe(false)
  })

  it('re-reads after a gap in seq: events were dropped', () => {
    const { link } = follow(NEW_LINK, hello(1))
    expect(follow(link, tick(3)).resync).toBe(true)
  })

  it('counts a calibration frame like any other in the sequence', () => {
    const calibration: StreamFrame = { type: 'calibration', seq: 2, asset_id: 'M0021' }
    const { link } = follow(NEW_LINK, hello(1))
    const step = follow(link, calibration)
    expect(step.resync).toBe(false)
    expect(follow(step.link, tick(4)).resync).toBe(true)
  })

  it('counts an operation frame like any other in the sequence', () => {
    const operation: StreamFrame = {
      type: 'operation',
      seq: 2,
      operation: {
        operation_id: 'op-1',
        kind: 'all_on',
        state: 'running',
        started_at: '2026-12-01T09:00:00+00:00',
        started_by: 'dana@example.org',
        targets: [],
        current: null,
        switched: [],
        failed: [],
        skipped: [],
      },
    }
    const { link } = follow(NEW_LINK, hello(1))
    const step = follow(link, operation)
    expect(step.resync).toBe(false)
    expect(follow(step.link, tick(4)).resync).toBe(true)
  })

  it('re-reads when the server says it dropped events', () => {
    const { link } = follow(NEW_LINK, hello(1))
    expect(follow(link, resync(2)).resync).toBe(true)
  })

  it('re-reads on any later hello: whatever happened while disconnected was missed', () => {
    let { link } = follow(NEW_LINK, hello(1))
    link = follow(link, tick(2)).link
    expect(follow(link, hello(1)).resync).toBe(true)
    expect(follow(link, hello(1, 'e2')).resync).toBe(true)
  })

  it('steps over a kind of frame this app doesn’t know yet, rather than dropping the connection', () => {
    const { link } = follow(NEW_LINK, hello(1))
    const bye = { type: 'bye', seq: 2 } as unknown as StreamFrame
    const step = follow(link, bye)
    expect(step).toEqual({ link: { lastSeq: 2 }, resync: false })
    expect(follow(step.link, tick(3)).resync).toBe(false)
  })

  it('counts from the hello of a new connection, not the last one', () => {
    let { link } = follow(NEW_LINK, hello(1))
    link = follow(link, tick(2)).link
    link = follow(link, tick(3)).link
    link = follow(link, hello(1)).link
    expect(follow(link, tick(2)).resync).toBe(false)
  })
})

describe('applyTick', () => {
  it('takes each game’s live fields by asset tag', () => {
    const live = applyTick({}, tick(2, [tickGame(), tickGame({ asset_id: 'M0001', status: 'no_draw' })]))
    expect(live['M0021']?.status).toBe('attract')
    expect(live['M0001']?.status).toBe('no_draw')
  })

  it('keeps an unchanged game’s entry, so only what changed redraws', () => {
    const before = applyTick({}, tick(2, [tickGame(), tickGame({ asset_id: 'M0001' })]))
    const after = applyTick(before, tick(3, [tickGame(), tickGame({ asset_id: 'M0001', draw_watts: 140 })]))
    expect(after['M0021']).toBe(before['M0021'])
    expect(after['M0001']).not.toBe(before['M0001'])
  })
})

describe('withLive', () => {
  const game: Game = {
    asset_id: 'M0021',
    name: 'Whirlwind',
    year: 1990,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 100,
    status_since: '2026-11-30T12:00:00+00:00',
    lock_mode: null,
    lock_message: null,
    locked_since: null,
    pending_command: null,
  }

  it('lays a tick’s live fields over what was read, and keeps the rest', () => {
    const merged = withLive(game, tickGame({ status: 'off', activity: null, relay: 'off', draw_watts: 0 }))
    expect(merged).toMatchObject({ name: 'Whirlwind', year: 1990, status: 'off', relay: 'off', draw_watts: 0 })
  })

  it('is what was read when no tick has come', () => {
    expect(withLive(game, undefined)).toBe(game)
  })

  it('never brings an operator-only key from a tick into a visitor’s game', () => {
    expect(withLive(game, tickGame({ plug_id: 7 }))).not.toHaveProperty('plug_id')
  })
})

describe('gamesNow', () => {
  const read = (asset_id: string, status: Game['status']): Game => ({
    asset_id,
    name: asset_id,
    year: null,
    status,
    activity: null,
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 100,
    status_since: null,
    lock_mode: null,
    lock_message: null,
    locked_since: null,
    pending_command: null,
  })

  it('is every game as the stream last said, in the order read, and as read where it has said nothing', () => {
    const games = [read('A', 'attract'), read('B', 'attract')]
    const now = gamesNow(games, { A: tickGame({ asset_id: 'A', status: 'playing' }) })
    expect(now.map((game) => [game.asset_id, game.status])).toEqual([
      ['A', 'playing'],
      ['B', 'attract'],
    ])
    expect(now[1]).toBe(games[1])
  })
})

describe('reconnectDelay', () => {
  it('waits longer after each failed attempt, up to half a minute', () => {
    expect([1, 2, 3, 4, 5, 6, 7].map(reconnectDelay)).toEqual([1000, 2000, 4000, 8000, 16000, 30000, 30000])
  })
})

describe('resyncDelay', () => {
  it('re-reads at once when it hasn’t lately, and otherwise waits out the gap', () => {
    expect(resyncDelay(100_000, null)).toBe(0)
    expect(resyncDelay(100_000, 90_000)).toBe(0)
    expect(resyncDelay(100_000, 98_000)).toBe(3_000)
  })
})
