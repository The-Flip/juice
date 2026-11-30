// Every machine (`GET /api/v2/machines`), A–Z.
import { useQuery } from '@tanstack/react-query'
import type { MachineList } from '@/api/schema'
import { getJson } from '@/api/client'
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
