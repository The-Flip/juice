// Where every game stands (`GET /api/v2/floor-map`).
import { useQuery } from '@tanstack/react-query'
import type { FloorMap } from '@/api/schema'
import { getJson } from '@/api/client'

export const FLOOR_MAP_KEY = ['floor-map'] as const

/** One read of the map, for a screen that must know it now (a save that went unanswered). */
export function readFloorMap(signal?: AbortSignal): Promise<FloorMap> {
  return getJson<FloorMap>('/api/v2/floor-map', { signal })
}

/**
 * The room and every game's place in it. It changes only when the layout is
 * saved, so it is read once, and again when the stream says it was saved or
 * may have missed a save (src/floor/useFloorStream.ts; api_v2.md §4, §5).
 */
export function useFloorMap() {
  return useQuery({
    queryKey: FLOOR_MAP_KEY,
    // A read given up for a newer one is aborted, not downloaded for nothing.
    queryFn: ({ signal }) => readFloorMap(signal),
    staleTime: Infinity,
  })
}
