import { useQueryClient, type QueryClient } from '@tanstack/react-query'
import { useEffect } from 'react'
import { calibrationMayHaveChanged } from '@/api/calibration'
import { getJson, isJuiceAnswer } from '@/api/client'
import { EVENTS_KEY, gameEventsKey } from '@/api/events'
import { FLOOR_MAP_KEY } from '@/api/floorMap'
import type { FloorMap, InfrastructureList } from '@/api/schema'
import { STRIPS_KEY } from '@/api/strips'
import { startFloorStream } from './connection'
import { useFloor } from './store'

/** Keeps the floor live while the app is open. Mounted once, by the shell. */
export function useFloorStream() {
  const queryClient = useQueryClient()
  useEffect(
    // What the screen shows comes from the game reads; re-read those. Not
    // one juice has answered with a refusal ("no machine with asset id …"): asking again
    // gets the same answer, on every connection.
    () =>
      startFloorStream(
        () => {
          // Who did what, too, though not waited on: its failure is its own to show.
          void queryClient.invalidateQueries({ queryKey: EVENTS_KEY })
          // What juice can't reach is kept from the stream, and a missed frame
          // may have changed it. On its own: its failure leaves the list as the
          // stream last said, and mustn't hold up the games.
          const heardBefore = useFloor.getState().unreachableHeard
          queryClient
            .fetchQuery({ queryKey: ['infrastructure'], queryFn: () => getJson<InfrastructureList>('/api/v2/infrastructure'), staleTime: 0 })
            .then((read) => useFloor.getState().takeUnreachableRead(read.infrastructure, heardBefore))
            .catch((error: unknown) => console.error('juice: re-reading what juice can’t reach failed', error))
          stripsMayHaveChanged(queryClient)
          calibrationMayHaveChanged(queryClient)
          return queryClient.refetchQueries(
            { queryKey: ['games'], type: 'active', predicate: (query) => !isJuiceAnswer(query.state.error) },
            { throwOnError: true },
          )
        },
        // A command that ended has its row in the audit log.
        (assetId) => void queryClient.invalidateQueries({ queryKey: gameEventsKey(assetId) }),
        // The map is read once (src/api/floorMap.ts); a save is the one thing
        // that changes it. Not again for a save it already holds (the one this
        // device just made comes back in the save's own answer), unless a read
        // is on its way: that one began before this frame, and may be of a
        // layout since replaced.
        (version) => {
          const reading = queryClient.isFetching({ queryKey: FLOOR_MAP_KEY }) > 0
          if (!reading && version !== null && queryClient.getQueryData<FloorMap>(FLOOR_MAP_KEY)?.version === version) return
          // Cancelled first, so its answer is dropped: a read still on its way
          // is otherwise joined rather than started again, and lands as the map.
          void queryClient
            .cancelQueries({ queryKey: FLOOR_MAP_KEY })
            .then(() => queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY }))
            // Neither rejects (a failed read is the map's own error, on the
            // hub); caught so a change to that can't go unhandled.
            .catch((error: unknown) => console.error('juice: asking for the floor map again failed', error))
        },
        // A strip renamed, or a game moved outlets.
        () => stripsMayHaveChanged(queryClient),
        // An outlet with no game switched: its status is in the strips' read.
        () => stripsMayHaveChanged(queryClient),
        // A game's calibration session changed.
        () => calibrationMayHaveChanged(queryClient),
      ),
    [queryClient],
  )
}

/**
 * The strips (signed in only) as read are out of date. Cancelled first, as the
 * map is: a read still on its way began before what changed, and the first
 * one, with nothing read yet, would otherwise be joined rather than started
 * again. Its failure is its own screen's to show.
 */
function stripsMayHaveChanged(queryClient: QueryClient) {
  void queryClient
    .cancelQueries({ queryKey: STRIPS_KEY })
    .then(() => queryClient.invalidateQueries({ queryKey: STRIPS_KEY }))
    .catch((error: unknown) => console.error('juice: asking for the strips again failed', error))
}
