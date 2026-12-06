// The audit log for one game (api_v2.md §7 power-events): signed in only.
import { useQuery } from '@tanstack/react-query'
import type { PowerEventList } from '@/api/schema'
import { getJson } from '@/api/client'

// Enough for the page's five entries once a reboot's two halves are one.
const EVENTS_READ = 10

/**
 * The game's latest power events, newest first. Read again by the stream
 * when a command or a label change on the game ends, when it is locked or
 * unlocked, and on reconnecting (src/floor/connection.ts).
 */
export function useGameEvents(assetId: string, enabled: boolean) {
  return useQuery({
    queryKey: gameEventsKey(assetId),
    queryFn: () =>
      getJson<PowerEventList>(`/api/v2/power-events?asset_id=${encodeURIComponent(assetId)}&limit=${EVENTS_READ}`),
    enabled,
  })
}

// Not under ['games']: the stream's re-read of those waits on every one,
// and an audit log that failed to load would hold up the floor's.
export const EVENTS_KEY = ['power-events'] as const

export function gameEventsKey(assetId: string) {
  return [...EVENTS_KEY, assetId] as const
}
