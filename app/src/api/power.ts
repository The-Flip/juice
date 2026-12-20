// A game's power over a stretch of time (api_v2.md §7 "Power history"), and
// the events to mark on it. Read through TanStack Query's client, by the graph,
// as it is moved: what it needs depends on where it is looking.
import type { QueryClient } from '@tanstack/react-query'
import type { MachinePower, PowerEventList } from '@/api/schema'
import { getJson } from '@/api/client'
import { type Power, fromMachinePower } from '@/domain/power'

const iso = (at: number) => new Date(at).toISOString()
const READ_TIMEOUT_MS = 20_000

/** The game's power from `start` to `end`, in buckets of `step` (all ms). */
export function readGamePower(client: QueryClient, assetId: string, start: number, end: number, step: number): Promise<Power> {
  const path = `/api/v2/machines/${encodeURIComponent(assetId)}/power?start=${iso(start)}&end=${iso(end)}&step=${step / 1000}`
  return client.fetchQuery({
    queryKey: ['power', assetId, start, end, step],
    // A read that hangs would hold up the graph's next at its step: past 20 s it has failed.
    queryFn: async ({ signal }) =>
      fromMachinePower(await getJson<MachinePower>(path, { signal: AbortSignal.any([signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) })),
    // The live edge comes from the stream; a stretch once read is kept as read.
    staleTime: Infinity,
    // The graph tries again itself, more slowly, and says so meanwhile.
    retry: false,
    gcTime: 60_000,
  })
}

// As many as a graph's three days can label.
const GRAPH_EVENTS = 200

/** What was done to the game from `since` to `until`, newest first. Signed in only. */
export function gameEventsPath(assetId: string, since: number, until: number): string {
  return `/api/v2/power-events?asset_id=${encodeURIComponent(assetId)}&since=${iso(since)}&until=${iso(until)}&limit=${GRAPH_EVENTS}`
}

export function readGameEvents(path: string): Promise<PowerEventList> {
  return getJson<PowerEventList>(path)
}
