// Putting a game on an outlet, moving it there, and taking a game off the
// floor (api_v2.md §6 "Outlets"): juice writes the Kasa labels, and the
// stream's `relabel` frames say how each went. Taking a game off the floor
// map as well is a floor-map save of its own.
import { queryOptions, useMutation, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { Relabel, RelabelPlan, RelabelStarted } from '@/api/schema'
import { ApiError, getJson, requestProblem, sendJson } from '@/api/client'
import { FLOOR_MAP_KEY, readFloorMap } from '@/api/floorMap'
import { placedFrom, placesToSave, takeOff } from '@/domain/floorEdit'
import { relabelRefusalText, type Change, type MapLine } from '@/domain/relabels'
import { untilRelabelEnds, useFloor } from '@/floor/store'

const gamePath = (plugId: number) => `/api/v2/outlets/${plugId}/game`
const labelPath = (plugId: number) => `/api/v2/outlets/${plugId}/label`

/** What a change would write now. Never kept: the floor moves. */
export function relabelPreviewQuery(change: Change) {
  return queryOptions({
    queryKey: ['relabel-preview', change],
    queryFn: ({ signal }) => getJson<RelabelPlan>(previewPath(change), { signal }),
    staleTime: 0,
    gcTime: 0,
    retry: false,
  })
}

function previewPath(change: Change): string {
  switch (change.kind) {
    case 'put':
      return `${gamePath(change.plugId)}/preview?asset_id=${encodeURIComponent(change.assetId)}`
    case 'free':
      return `${gamePath(change.plugId)}/preview`
    case 'label':
      return `${labelPath(change.plugId)}/preview?label=${encodeURIComponent(change.label)}`
    default: {
      const unknown: never = change
      throw new Error(`unknown change: ${JSON.stringify(unknown)}`)
    }
  }
}

/**
 * Sends a change. The change as it started, or null when there was nothing
 * to do (the game already there, the outlet already free or so named).
 * Throws an ApiError when refused.
 */
export async function sendChange(change: Change): Promise<Relabel | null> {
  const response = await send(change)
  if (response.status !== 202) return null
  return ((await response.json()) as RelabelStarted).relabel
}

function send(change: Change): Promise<Response> {
  switch (change.kind) {
    case 'put':
      return sendJson('PUT', gamePath(change.plugId), { asset_id: change.assetId })
    case 'free':
      // The game confirmed, not one put there since: juice refuses if it has changed.
      return sendJson('DELETE', `${gamePath(change.plugId)}?asset_id=${encodeURIComponent(change.assetId)}`)
    case 'label':
      return sendJson('PUT', labelPath(change.plugId), { label: change.label })
    default: {
      const unknown: never = change
      throw new Error(`unknown change: ${JSON.stringify(unknown)}`)
    }
  }
}

/**
 * Takes one game off the floor map, from the layout as it is now. A save
 * someone made in between (409 `layout_changed`) is read again and the game
 * taken off that one: taking one game off merges nothing. `not_on_it` when
 * it wasn't on the map.
 */
export async function takeOffFloorMap(queryClient: QueryClient, assetId: string): Promise<'saved' | 'not_on_it'> {
  for (let attempt = 1; ; attempt++) {
    const map = await readFloorMap()
    const placed = placedFrom(map)
    if (!(assetId in placed)) return 'not_on_it'
    try {
      const response = await sendJson('PUT', '/api/v2/floor-map', { version: map.version, places: placesToSave(takeOff(placed, assetId)) })
      await response.json()
      // Read again rather than taking the answer, which a save made since may already be ahead of.
      void queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY })
      return 'saved'
    } catch (error) {
      if (attempt < 2 && error instanceof ApiError && error.code === 'layout_changed') continue
      throw error
    }
  }
}

/**
 * Sending a change from the sheet: held by the strip's page, so what follows
 * it (taking the game off the floor map once its outlet is free) goes on
 * whatever the sheet does meanwhile, and how that went is kept in the floor
 * store beside the change. `onSent` is told the change, or null when there
 * was nothing to do, with what was asked.
 */
export function useSendChange(onSent: (relabel: Relabel | null, change: Change) => void) {
  const queryClient = useQueryClient()
  const send = useMutation({
    networkMode: 'always',
    mutationFn: ({ change }: { change: Change; offMap: boolean }) => sendChange(change),
    onSuccess: (relabel, { change, offMap }) => {
      if (relabel) useFloor.getState().takeRelabel(relabel)
      onSent(relabel, change)
      if (relabel && offMap && change.kind === 'free') void offTheMap(relabel, change.assetId)
    },
    onError: (error: unknown) => {
      // The refusal names the change already going: show that one too.
      if (error instanceof ApiError && error.detail?.relabel) useFloor.getState().takeRelabel(error.detail.relabel)
      if (requestProblem(error).kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
    },
  })

  async function offTheMap(started: Relabel, assetId: string) {
    const say = (line: MapLine) => useFloor.getState().setRelabelMap(started.relabel_id, line)
    const ended = await untilRelabelEnds(started)
    // Lost track: it may have ended while this client wasn't listening.
    if (ended.heard === 'lost') return say({ kind: 'lost' })
    if (ended.relabel.state !== 'done') return say({ kind: 'not_tried' })
    say({ kind: 'saving' })
    try {
      say({ kind: await takeOffFloorMap(queryClient, assetId) })
    } catch (error) {
      say({ kind: 'failed', why: relabelRefusalText(error, 'checking', []) })
    }
  }

  return {
    send: (change: Change, offMap: boolean) => send.mutate({ change, offMap }),
    sending: send.isPending,
    error: send.isError ? send.error : null,
    reset: () => send.reset(),
  }
}
