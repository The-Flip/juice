// Where every game stands (`GET /api/v2/floor-map`).
import { useQuery } from '@tanstack/react-query'
import type { FloorMap } from '@/api/schema'
import { getJson } from '@/api/client'

/**
 * The room and every game's place in it. It changes only when the layout is
 * edited, so it is read once and not again on a resync (api_v2.md §4).
 */
export function useFloorMap() {
  return useQuery({
    queryKey: ['floor-map'],
    queryFn: () => getJson<FloorMap>('/api/v2/floor-map'),
    staleTime: Infinity,
  })
}
