// Switching a machine: POST power or reboot (api_v2.md §6). The answer only
// says whether there is a command to follow; how it ends comes on the stream.
import { useMutationState, type MutationState } from '@tanstack/react-query'
import type { CommandAccepted } from '@/api/schema'
import { postJson } from '@/api/client'
import type { Kind, Press } from '@/domain/commands'

export type Answer = { kind: 'accepted'; accepted: CommandAccepted } | { kind: 'already' }

/** Throws an ApiError when refused, and a TypeError when juice never answered. */
export async function sendCommand(assetId: string, kind: Kind): Promise<Answer> {
  const machine = `/api/v2/machines/${encodeURIComponent(assetId)}`
  const response =
    kind === 'reboot' ? await postJson(`${machine}/reboot`) : await postJson(`${machine}/power`, { on: kind === 'turn_on' })
  // 202: a command to follow. 200: the machine was already that way (an AlreadyThere).
  if (response.status === 202) return { kind: 'accepted', accepted: (await response.json()) as CommandAccepted }
  return { kind: 'already' }
}

/** The mutation key of the presses on one machine. */
export function pressKey(assetId: string) {
  return ['press', assetId] as const
}

/**
 * The latest press on a machine, from TanStack Query's mutation cache: it
 * outlives the screen that pressed, so a sheet (or a machine page) left
 * mid-press and come back to finds it waiting, or answered. Null for none,
 * and once the cache lets an old one go (five minutes unwatched).
 */
export function useLatestPress(assetId: string): Press | null {
  const presses = useMutationState({
    filters: { mutationKey: pressKey(assetId) },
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
