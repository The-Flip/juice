// A game's power over a stretch of time (api_v2.md §7 "Power history"), and
// the events to mark on it. Read through TanStack Query's client, by the graph,
// as it is moved: what it needs depends on where it is looking.
import type { QueryClient } from '@tanstack/react-query'
import type { MachinePower, PowerEventList, StripPower } from '@/api/schema'
import { getJson } from '@/api/client'
import { type Lane, type Power, SLOWEST_READ, fromMachinePower } from '@/domain/power'
import { fromStripPower } from '@/domain/stripPower'
import { outletColour } from '@/domain/strips'

const iso = (at: number) => new Date(at).toISOString()
const READ_TIMEOUT_MS = SLOWEST_READ

/** The game's power from `start` to `end`, in buckets of `step` (all ms). */
export function readGamePower(client: QueryClient, assetId: string, start: number, end: number, step: number): Promise<Lane[]> {
  const path = `/api/v2/machines/${encodeURIComponent(assetId)}/power?start=${iso(start)}&end=${iso(end)}&step=${step / 1000}`
  return client.fetchQuery({
    queryKey: ['power', assetId, start, end, step],
    // A read that hangs would hold up the graph's next at its step: past 20 s it has failed.
    queryFn: async ({ signal }): Promise<Lane[]> => {
      const power: Power = fromMachinePower(
        await getJson<MachinePower>(path, { signal: AbortSignal.any([signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) }),
      )
      return [{ key: assetId, power }]
    },
    // The live edge comes from the stream; a stretch once read is kept as read.
    staleTime: Infinity,
    // The graph tries again itself, more slowly, and says so meanwhile.
    retry: false,
    gcTime: 60_000,
  })
}

/** A strip's outlets' power from `start` to `end`, in buckets of `step` (all ms), one lane per outlet keyed by its plug. */
export function readStripPower(client: QueryClient, deviceId: string, start: number, end: number, step: number): Promise<Lane[]> {
  const path = `/api/v2/strips/${encodeURIComponent(deviceId)}/power?start=${iso(start)}&end=${iso(end)}&step=${step / 1000}`
  return client.fetchQuery({
    queryKey: ['strip-power', deviceId, start, end, step],
    queryFn: async ({ signal }) =>
      fromStripPower(await getJson<StripPower>(path, { signal: AbortSignal.any([signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) })).map(
        (outlet) => ({ key: String(outlet.plugId), power: outlet.power, colour: outletColour(outlet.outlet) }),
      ),
    staleTime: Infinity,
    gcTime: 60_000,
    retry: false,
  })
}

// As many as a graph's three days can label.
const GRAPH_EVENTS = 200

/** What was done to the game from `since` to `until`, newest first. Signed in only. */
export function gameEventsPath(assetId: string, since: number, until: number): string {
  return `/api/v2/power-events?asset_id=${encodeURIComponent(assetId)}&since=${iso(since)}&until=${iso(until)}&limit=${GRAPH_EVENTS}`
}

// Four days of a busy museum is a few hundred. Past this many, the newest are marked.
const MOST_EVENT_PAGES = 10
export const MOST_GRAPH_EVENTS = MOST_EVENT_PAGES * GRAPH_EVENTS

/**
 * Every event `path` asks for, following its cursor: a page is only the newest
 * 200, and no more than the newest 2000 (`next_before` is not null when
 * there were more). Fails, to be said, if it takes
 * over 20 s in all or `signal` aborts.
 */
export async function readGameEvents(path: string, signal: AbortSignal): Promise<PowerEventList> {
  const deadline = new AbortController()
  const timer = setTimeout(() => deadline.abort(new DOMException('the events took too long to read', 'TimeoutError')), READ_TIMEOUT_MS)
  const both = AbortSignal.any([signal, deadline.signal])
  try {
    const events: PowerEventList['events'] = []
    let before: number | null = null
    for (let page = 0; page < MOST_EVENT_PAGES; page++) {
      const got: PowerEventList = await getJson<PowerEventList>(before === null ? path : `${path}&before=${before}`, { signal: both })
      events.push(...got.events)
      before = got.next_before
      if (before === null) break
    }
    return { events, next_before: before }
  } finally {
    clearTimeout(timer)
  }
}
