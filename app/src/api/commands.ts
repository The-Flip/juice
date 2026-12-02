// Switching a machine: POST power or reboot (api_v2.md §6). The answer only
// says whether there is a command to follow; how it ends comes on the stream.
import type { CommandAccepted } from '@/api/schema'
import { postJson } from '@/api/client'
import type { Kind } from '@/domain/commands'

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
