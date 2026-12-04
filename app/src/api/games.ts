// Games: every one, A–Z, and one at a time.
import { useQuery } from '@tanstack/react-query'
import type { MachineList } from '@/api/schema'
import type { Game } from '@/domain/games'
import { getJson, isJuiceAnswer } from '@/api/client'
import { gamesByName } from '@/domain/games'

// Module-level, so TanStack Query sorts once per response, not once per render.
const sortedByName = (list: MachineList) => gamesByName(list.machines)

/**
 * A snapshot, refetched when the tab is focused again. Not live: the stream
 * keeps games current once the floor store exists, and api_v2.md §1 rules
 * out a refresh timer.
 */
export function useGames() {
  return useQuery({
    queryKey: ['games'],
    queryFn: () => getJson<MachineList>('/api/v2/machines'),
    select: sortedByName,
  })
}

/** One game (`GET /api/v2/machines/{asset_id}`). A snapshot, like the list. */
export function useGame(assetId: string) {
  return useQuery({
    queryKey: ['games', assetId],
    queryFn: () => getJson<Game>(`/api/v2/machines/${encodeURIComponent(assetId)}`),
    // "No such game" won't change by looking again, and a refetch would
    // swap that page for a "Trying juice again…" alert while it ran.
    refetchOnWindowFocus: (query) => !isJuiceAnswer(query.state.error),
  })
}
