// Switching a game: POST power or reboot (api_v2.md §6); or an outlet with
// no game, by its own power route ("Outlets"). The answer only says whether
// there is a command to follow; how it ends comes on the stream.
import { useMutationState, type MutationState } from '@tanstack/react-query'
import type { CommandAccepted } from '@/api/schema'
import { sendJson } from '@/api/client'
import type { Kind, Press } from '@/domain/commands'

export type Answer = { kind: 'accepted'; accepted: CommandAccepted } | { kind: 'already' }

/** Throws an ApiError when refused, and a TypeError when juice never answered. */
export async function sendCommand(assetId: string, kind: Kind): Promise<Answer> {
  const game = `/api/v2/machines/${encodeURIComponent(assetId)}`
  const response =
    kind === 'reboot' ? await sendJson('POST', `${game}/reboot`) : await sendJson('POST', `${game}/power`, { on: kind === 'turn_on' })
  return answerOf(response)
}

/** On or Off for an outlet, by its own route. Throws as `sendCommand` does. */
export async function sendOutletCommand(plugId: number, kind: OutletKind): Promise<Answer> {
  return answerOf(await sendJson('POST', `/api/v2/outlets/${plugId}/power`, { on: kind === 'turn_on' }))
}

/** What an outlet with no game can be asked to do: there is nothing to reboot. */
export type OutletKind = Exclude<Kind, 'reboot'>

// 202: a command to follow. 200: it was already that way (an AlreadyThere).
async function answerOf(response: Response): Promise<Answer> {
  if (response.status === 202) return { kind: 'accepted', accepted: (await response.json()) as CommandAccepted }
  return { kind: 'already' }
}

/** The mutation key of the presses on one game. */
export function pressKey(assetId: string) {
  return ['press', assetId] as const
}

/** The mutation key of the presses on one outlet with no game. */
export function outletPressKey(plugId: number) {
  return ['press', 'outlet', plugId] as const
}

/**
 * The latest press on a game or outlet (its `pressKey` or `outletPressKey`),
 * from TanStack Query's mutation cache: it outlives the screen that pressed,
 * so a sheet (or a game page) left mid-press and come back to finds it
 * waiting, or answered. Null for none, and once the cache lets an old one go
 * (five minutes unwatched).
 */
export function useLatestPress(key: ReturnType<typeof pressKey> | ReturnType<typeof outletPressKey>): Press | null {
  const presses = useMutationState({
    filters: { mutationKey: key, exact: true },
    select: (mutation) => mutation.state as MutationState<Answer, unknown, Kind>,
  })
  const last = presses.at(-1)
  if (!last || last.variables === undefined) return null
  const pressed = { kind: last.variables, at: last.submittedAt }
  switch (last.status) {
    case 'idle':
      return null
    case 'pending':
      return { ...pressed, answer: 'waiting' }
    case 'success':
      if (!last.data) throw new Error('a press answered with nothing')
      return { ...pressed, answer: last.data.kind }
    case 'error':
      return { ...pressed, answer: 'refused', error: last.error }
    default: {
      const unknown: never = last.status
      throw new Error(`unknown press status: ${String(unknown)}`)
    }
  }
}
