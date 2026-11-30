// Machines: every one, A–Z, and one at a time.
import { useQuery } from '@tanstack/react-query'
import type { Machine, MachineList } from '@/api/schema'
import { getJson, isJuiceAnswer } from '@/api/client'
import { machinesByName } from '@/domain/machines'

// Module-level, so TanStack Query sorts once per response, not once per render.
const sortedByName = (list: MachineList) => machinesByName(list.machines)

/**
 * A snapshot, refetched when the tab is focused again. Not live: the stream
 * keeps machines current once the floor store exists, and api_v2.md §1 rules
 * out a refresh timer.
 */
export function useMachines() {
  return useQuery({
    queryKey: ['machines'],
    queryFn: () => getJson<MachineList>('/api/v2/machines'),
    select: sortedByName,
  })
}

/** One machine (`GET /api/v2/machines/{asset_id}`). A snapshot, like the list. */
export function useMachine(assetId: string) {
  return useQuery({
    queryKey: ['machines', assetId],
    queryFn: () => getJson<Machine>(`/api/v2/machines/${encodeURIComponent(assetId)}`),
    // "No such machine" won't change by looking again, and a refetch would
    // swap that page for a "Trying juice again…" alert while it ran.
    refetchOnWindowFocus: (query) => !isJuiceAnswer(query.state.error),
  })
}
