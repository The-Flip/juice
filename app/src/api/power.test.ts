import { afterEach, describe, expect, it, vi } from 'vitest'
import type { PowerEvent } from './schema'
import { readGameEvents } from './power'

const event = (event_id: number) => ({ event_id }) as PowerEvent
const answer = (body: unknown) => new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } })

afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

describe('readGameEvents', () => {
  it('reads every page of the stretch asked for, not just the newest', async () => {
    const asked: string[] = []
    vi.stubGlobal('fetch', async (path: string) => {
      asked.push(path)
      return path.includes('before=')
        ? answer({ events: [event(2), event(1)], next_before: null })
        : answer({ events: [event(4), event(3)], next_before: 3 })
    })
    const got = await readGameEvents('/api/v2/power-events?asset_id=M0021&since=a&until=b&limit=2', new AbortController().signal)
    expect(got.events.map((e) => e.event_id)).toEqual([4, 3, 2, 1])
    expect(asked[1]).toBe('/api/v2/power-events?asset_id=M0021&since=a&until=b&limit=2&before=3')
  })

  it('marks the newest 2000 of a stretch with more, rather than none', async () => {
    let asked = 0
    vi.stubGlobal('fetch', async () => {
      asked++
      return answer({ events: Array.from({ length: 200 }, (_, i) => event(100_000 - asked * 200 - i)), next_before: 1 })
    })
    const got = await readGameEvents('/api/v2/power-events?limit=200', new AbortController().signal)
    expect(asked).toBe(10)
    expect(got.events).toHaveLength(2000)
  })

  it('gives up on a read that is never answered, so its failure can be said', async () => {
    vi.useFakeTimers()
    vi.stubGlobal('fetch', (_: string, { signal }: { signal: AbortSignal }) =>
      new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason))),
    )
    const failed = readGameEvents('/api/v2/power-events?limit=2', new AbortController().signal).catch((error: unknown) => error)
    await vi.advanceTimersByTimeAsync(20_000)
    expect(await failed).toMatchObject({ name: 'TimeoutError' })
  })
})
