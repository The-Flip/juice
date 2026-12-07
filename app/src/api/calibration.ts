// Calibration labelling (`/api/v2/calibration`, control_power only;
// api_v2.md §6, "Calibration").
import { useEffect } from 'react'
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { CalibrationList } from '@/api/schema'
import { getJson, isJuiceAnswer, requestProblem } from '@/api/client'

export const CALIBRATION_KEY = ['calibration'] as const

/**
 * The floor's games with their labelled minutes and any running session. Read
 * again on the stream's word (src/floor/useFloorStream.ts), not on a timer:
 * nothing in it changes but by a session, and each change sends a frame. Only
 * mounted for someone who can control power: juice refuses anyone else.
 */
export function useCalibrationList() {
  const queryClient = useQueryClient()
  const list = useQuery({
    queryKey: CALIBRATION_KEY,
    queryFn: ({ signal }) => getJson<CalibrationList>('/api/v2/calibration', { signal }),
    refetchOnWindowFocus: (query) => !isJuiceAnswer(query.state.error),
  })
  // A session that ended asks who is looking again, so the shell says so at once.
  const sessionEnded = requestProblem(list.error).kind === 'session_ended'
  useEffect(() => {
    if (sessionEnded) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, queryClient])
  return list
}

/** What was read of calibration is out of date: a session changed, or frames were missed. */
export function calibrationMayHaveChanged(queryClient: QueryClient) {
  void queryClient
    .cancelQueries({ queryKey: CALIBRATION_KEY })
    .then(() => queryClient.invalidateQueries({ queryKey: CALIBRATION_KEY }))
    .catch((error: unknown) => console.error('juice: asking for calibration again failed', error))
}
