// Putting a game on an outlet, moving it there, and taking a game off the
// floor (api_v2.md §6 "Outlets"): juice writes the Kasa labels, and the
// stream's `relabel` frames say how each went. Taking a game off the floor
// map as well is a floor-map save of its own.
import { useEffect, useRef, useState } from 'react'
import { queryOptions, useMutation, useQueryClient, type QueryClient } from '@tanstack/react-query'
import type { Relabel, RelabelPlan, RelabelStarted, Strip } from '@/api/schema'
import { ApiError, getJson, requestProblem, sendJson } from '@/api/client'
import { FLOOR_MAP_KEY, readFloorMap } from '@/api/floorMap'
import { placedFrom, placesToSave, takeOff } from '@/domain/floorEdit'
import type { OutletRun, OutletState, OutletStep } from '@/domain/floorOutlets'
import { relabelRefusalText, type Change, type MapLine } from '@/domain/relabels'
import { dismissSeenRelabel, untilRelabelEnds, useFloor } from '@/floor/store'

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
      return `${gamePath(change.plugId)}/preview?asset_id=${encodeURIComponent(change.assetId)}${change.replacing ? `&replacing=${encodeURIComponent(change.replacing)}` : ''}`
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
      // The game being replaced, if any: juice refuses if another is there now.
      return sendJson('PUT', gamePath(change.plugId), change.replacing ? { asset_id: change.assetId, replacing: change.replacing } : { asset_id: change.assetId })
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

/**
 * Carrying out the outlet changes a floor map save's Review asked for, one
 * after another (the floor runs one change at a time), each bound to its
 * game. The first that fails or is refused stops the rest; leaving the page
 * starts no more, though the one already sent goes on.
 */
export function useOutletChanges() {
  const queryClient = useQueryClient()
  const [run, setRun] = useState<OutletRun[] | null>(null)
  const left = useRef(false)
  useEffect(() => {
    left.current = false
    return () => {
      left.current = true
    }
  }, [])

  async function start(steps: readonly OutletStep[], strips: readonly Strip[]) {
    let now: OutletRun[] = steps.map((step) => ({ ...step, state: { kind: 'waiting' } }))
    const say = (at: number, state: OutletState) => {
      now = now.map((each, i) => (i === at ? { ...each, state } : each))
      if (!left.current) setRun(now)
    }
    setRun(now)
    for (let at = 0; at < now.length; at++) {
      if (left.current) return
      say(at, { kind: 'changing' })
      const why = await changeOne(asChange(now[at]!), strips)
      if (why === null) {
        say(at, { kind: 'done' })
        continue
      }
      say(at, { kind: 'failed', why })
      for (let rest = at + 1; rest < now.length; rest++) say(rest, { kind: 'not_tried' })
      return
    }
  }

  /** Sends one change and waits for its labels: null when done, else why not. */
  async function changeOne(change: Change, strips: readonly Strip[]): Promise<string | null> {
    try {
      const relabel = await sendChange(change)
      // Nothing to do: it was so already.
      if (!relabel) return null
      useFloor.getState().takeRelabel(relabel)
      const ended = await untilRelabelEnds(relabel)
      if (ended.heard === 'lost') return 'Lost track of it. Look at its strip.'
      if (ended.relabel.state !== 'done') return 'Its label wasn’t written. Look at its strip.'
      // Said here as it went: the strip pages needn't say it again. One that failed they still do.
      dismissSeenRelabel(relabel.relabel_id)
      return null
    } catch (error) {
      if (error instanceof ApiError && error.detail?.relabel) useFloor.getState().takeRelabel(error.detail.relabel)
      if (requestProblem(error).kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
      return relabelRefusalText(error, 'sending', strips)
    }
  }

  return { run, start: (steps: readonly OutletStep[], strips: readonly Strip[]) => void start(steps, strips), clear: () => setRun(null) }
}

function asChange(step: OutletStep): Change {
  const { kind, plugId, assetId, name, replacing } = step
  if (kind === 'free') return { kind, plugId, assetId, name }
  return replacing ? { kind, plugId, assetId, name, replacing: replacing.assetId } : { kind, plugId, assetId, name }
}
