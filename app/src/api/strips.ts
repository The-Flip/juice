// Strips and their outlets (`GET /api/v2/strips`, signed in only), and naming one.
import { useEffect } from 'react'
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { Strip, StripList } from '@/api/schema'
import { getJson, isJuiceAnswer, requestProblem, sendJson } from '@/api/client'

export const STRIPS_KEY = ['strips'] as const

// The games on a strip are live from the stream; an outlet with no game has
// no ticks (they are per game), so its status is read again this often while
// a strips screen is open.
const OUTLETS_REREAD_MS = 15_000

/**
 * Every strip and plug: one read for the list and for each strip's page, so
 * the two never disagree. Read again on the stream's word
 * (src/floor/useFloorStream.ts) and every 15 s, but not after juice itself
 * refused (a session that ended): asking again gets the same answer. A
 * session that ended asks who is looking again, so the shell says so at once
 * and offers to sign in, rather than at its next look minutes later.
 */
export function useStrips() {
  const queryClient = useQueryClient()
  const strips = useQuery({
    queryKey: STRIPS_KEY,
    queryFn: ({ signal }) => getJson<StripList>('/api/v2/strips', { signal }),
    refetchInterval: (query) => (isJuiceAnswer(query.state.error) ? false : OUTLETS_REREAD_MS),
    refetchOnWindowFocus: (query) => !isJuiceAnswer(query.state.error),
  })
  const sessionEnded = requestProblem(strips.error).kind === 'session_ended'
  useEffect(() => {
    if (sessionEnded) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, queryClient])
  return strips
}

/** juice's name for a strip; empty gives it back its Kasa name. Answers with the strip as it now stands. */
export async function renameStrip(deviceId: string, name: string): Promise<Strip> {
  const response = await sendJson('PUT', `/api/v2/strips/${encodeURIComponent(deviceId)}/name`, { name })
  return (await response.json()) as Strip
}

/** The renamed strip, in this device's read at once, rather than at the next one. */
export function takeStrip(queryClient: QueryClient, strip: Strip) {
  queryClient.setQueryData<StripList>(STRIPS_KEY, (list) =>
    list && { strips: list.strips.map((each) => (each.device_id === strip.device_id ? strip : each)) },
  )
}
