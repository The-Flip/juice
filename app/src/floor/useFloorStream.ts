import { useQueryClient } from '@tanstack/react-query'
import { useEffect } from 'react'
import { getJson, isJuiceAnswer } from '@/api/client'
import { EVENTS_KEY, machineEventsKey } from '@/api/events'
import type { InfrastructureList } from '@/api/schema'
import { startFloorStream } from './connection'
import { useFloor } from './store'

/** Keeps the floor live while the app is open. Mounted once, by the shell. */
export function useFloorStream() {
  const queryClient = useQueryClient()
  useEffect(
    // What the screen shows comes from the machine reads; re-read those. Not
    // one juice has answered with a refusal ("no such machine"): asking again
    // gets the same answer, on every connection.
    () =>
      startFloorStream(
        () => {
          // Who did what, too, though not waited on: its failure is its own to show.
          void queryClient.invalidateQueries({ queryKey: EVENTS_KEY })
          // What juice can't reach is kept from the stream, and a missed frame
          // may have changed it. On its own: its failure leaves the list as the
          // stream last said, and mustn't hold up the machines.
          const heardBefore = useFloor.getState().unreachableHeard
          queryClient
            .fetchQuery({ queryKey: ['infrastructure'], queryFn: () => getJson<InfrastructureList>('/api/v2/infrastructure'), staleTime: 0 })
            .then((read) => useFloor.getState().takeUnreachableRead(read.infrastructure, heardBefore))
            .catch((error: unknown) => console.error('juice: re-reading what juice can’t reach failed', error))
          return queryClient.refetchQueries(
            { queryKey: ['machines'], type: 'active', predicate: (query) => !isJuiceAnswer(query.state.error) },
            { throwOnError: true },
          )
        },
        // A command that ended has its row in the audit log.
        (assetId) => void queryClient.invalidateQueries({ queryKey: machineEventsKey(assetId) }),
      ),
    [queryClient],
  )
}
