// Locking and unlocking a game: PUT and DELETE its lock (api_v2.md §6,
// "Locks"). Both answer with the game as it now stands.
import { useMutationState, type MutationState, type Query, type QueryClient } from '@tanstack/react-query'
import type { MachineList } from '@/api/schema'
import type { Game } from '@/domain/games'
import type { LockChange, LockChangeKind } from '@/domain/locks'
import { sendJson } from '@/api/client'

export type LockAsk = { change: 'lock'; mode: 'on' | 'off'; message: string } | { change: 'unlock' }

/** Throws an ApiError when refused, and a TypeError when juice never answered. */
export async function changeLock(assetId: string, ask: LockAsk): Promise<Game> {
  const path = `/api/v2/machines/${encodeURIComponent(assetId)}/lock`
  const response =
    ask.change === 'lock'
      ? await sendJson('PUT', path, { mode: ask.mode, message: ask.message.trim() || null })
      : await sendJson('DELETE', path)
  return (await response.json()) as Game
}

/**
 * Shows the game as juice answered, on every screen that read it, without
 * waiting for the stream's `lock` frame to have them read it again. A read of
 * them already under way may have left before the change and would land on
 * top of it, so it is started again: what it brings then is from after.
 * A first read (nothing shown yet) is left to finish rather than restarted,
 * and may show the game as it was until the `lock` frame's re-read.
 */
export function takeGame(queryClient: QueryClient, game: Game) {
  queryClient.setQueryData<Game>(['games', game.asset_id], (read) => (read ? game : read))
  queryClient.setQueryData<MachineList>(['games'], (read) =>
    read ? { ...read, machines: read.machines.map((each) => (each.asset_id === game.asset_id ? game : each)) } : read,
  )
  const underWay = (query: Query) => query.state.fetchStatus === 'fetching' && query.state.data !== undefined
  // Not waited on: the lock is done, and a failed read shows its own error.
  void queryClient.refetchQueries({ queryKey: ['games', game.asset_id], exact: true, predicate: underWay })
  void queryClient.refetchQueries({ queryKey: ['games'], exact: true, predicate: underWay })
}

/** The mutation key of the locks and unlocks on one game. */
export function lockKey(assetId: string) {
  return ['lock', assetId] as const
}

/** The latest lock or unlock asked for on a game, from the mutation cache, as `useLatestPress` keeps presses. */
export function useLatestLockChange(assetId: string): LockChange | null {
  const changes = useMutationState({
    filters: { mutationKey: lockKey(assetId) },
    select: (mutation) => mutation.state as MutationState<Game, unknown, LockAsk>,
  })
  const last = changes.at(-1)
  if (!last || last.variables === undefined) return null
  const asked: { change: LockChangeKind; at: number } = { change: last.variables.change, at: last.submittedAt }
  switch (last.status) {
    case 'idle':
      return null
    case 'pending':
      return { ...asked, answer: 'waiting' }
    case 'success':
      return { ...asked, answer: 'done' }
    case 'error':
      return { ...asked, answer: 'refused', error: last.error }
    default: {
      const unknown: never = last.status
      throw new Error(`unknown lock status: ${String(unknown)}`)
    }
  }
}
