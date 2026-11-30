import { useQueryClient } from '@tanstack/react-query'
import { useEffect } from 'react'
import { startFloorStream } from './connection'

/** Keeps the floor live while the app is open. Mounted once, by the shell. */
export function useFloorStream() {
  const queryClient = useQueryClient()
  useEffect(
    // What the screen shows comes from the machine reads; re-read those.
    () =>
      startFloorStream(() =>
        queryClient.refetchQueries({ queryKey: ['machines'], type: 'active' }, { throwOnError: true }),
      ),
    [queryClient],
  )
}
