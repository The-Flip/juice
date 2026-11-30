import { useQueryClient } from '@tanstack/react-query'
import { useEffect } from 'react'
import { isJuiceAnswer } from '@/api/client'
import { startFloorStream } from './connection'

/** Keeps the floor live while the app is open. Mounted once, by the shell. */
export function useFloorStream() {
  const queryClient = useQueryClient()
  useEffect(
    // What the screen shows comes from the machine reads; re-read those. Not
    // one juice has answered with a refusal ("no such machine"): asking again
    // gets the same answer, on every connection.
    () =>
      startFloorStream(() =>
        queryClient.refetchQueries(
          { queryKey: ['machines'], type: 'active', predicate: (query) => !isJuiceAnswer(query.state.error) },
          { throwOnError: true },
        ),
      ),
    [queryClient],
  )
}
