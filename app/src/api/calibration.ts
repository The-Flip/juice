// Calibration labelling (`/api/v2/calibration`, control_power only;
// api_v2.md §6, "Calibration").
import { useEffect } from 'react'
import { useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { CalibrationDetail, CalibrationList } from '@/api/schema'
import type { CalibrationLabel } from '@/domain/calibration'
import { getJson, isJuiceAnswer, requestProblem, sendJson } from '@/api/client'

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

/** One game's calibration: its cut-offs, minutes, running session and recent sessions. Read again as the list is. */
export function useCalibrationDetail(assetId: string) {
  const queryClient = useQueryClient()
  const detail = useQuery({
    queryKey: calibrationKey(assetId),
    queryFn: ({ signal }) => getJson<CalibrationDetail>(`${gamePath(assetId)}/calibration`, { signal }),
    // "No game on the floor" won't change by asking again.
    refetchOnWindowFocus: (query) => !isJuiceAnswer(query.state.error),
  })
  const sessionEnded = requestProblem(detail.error).kind === 'session_ended'
  useEffect(() => {
    if (sessionEnded) void queryClient.invalidateQueries({ queryKey: ['me'] })
  }, [sessionEnded, queryClient])
  return detail
}

export function calibrationKey(assetId: string) {
  return [...CALIBRATION_KEY, assetId] as const
}

function gamePath(assetId: string) {
  return `/api/v2/machines/${encodeURIComponent(assetId)}`
}

export type SessionAsk = { change: 'start'; label: CalibrationLabel } | { change: 'stop' } | { change: 'cancel' }

/** Starts (or switches to) a label, stops, or cancels. Throws an ApiError when refused, a TypeError when juice never answered. */
export async function changeSession(assetId: string, ask: SessionAsk): Promise<CalibrationDetail> {
  const path = `${gamePath(assetId)}/calibration/session`
  let response: Response
  switch (ask.change) {
    case 'start':
      response = await sendJson('PUT', path, { label: ask.label })
      break
    case 'stop':
      response = await sendJson('POST', `${path}/stop`)
      break
    case 'cancel':
      response = await sendJson('DELETE', path)
      break
    default: {
      const unknown: never = ask
      throw new Error(`unknown session change: ${JSON.stringify(unknown)}`)
    }
  }
  return (await response.json()) as CalibrationDetail
}

/**
 * Shows the game's calibration as juice answered at once, and the list as
 * out of date: the stream's `calibration` frame would say so too, a moment later.
 */
export function takeCalibration(queryClient: QueryClient, detail: CalibrationDetail) {
  // A read of the game already under way left before the change: cancelled, so
  // it can't land after this and put the old session back.
  void queryClient
    .cancelQueries({ queryKey: calibrationKey(detail.asset_id), exact: true })
    .then(() => queryClient.setQueryData(calibrationKey(detail.asset_id), detail))
    // And read it again: the answer is how things stood when juice gave it,
    // and a change from another device may already have come after.
    .then(() => queryClient.invalidateQueries({ queryKey: calibrationKey(detail.asset_id), exact: true }))
    .catch((error: unknown) => console.error('juice: showing the calibration juice answered failed', error))
  void queryClient.invalidateQueries({ queryKey: CALIBRATION_KEY, exact: true })
}

/** What was read of calibration is out of date: a session changed, or frames were missed. */
export function calibrationMayHaveChanged(queryClient: QueryClient) {
  void queryClient
    .cancelQueries({ queryKey: CALIBRATION_KEY })
    .then(() => queryClient.invalidateQueries({ queryKey: CALIBRATION_KEY }))
    .catch((error: unknown) => console.error('juice: asking for calibration again failed', error))
}
