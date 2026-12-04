import { Lock } from 'lucide-react'
import type { Game } from '@/domain/games'
import { useSession } from '@/api/me'
import { lockNote } from '@/domain/locks'

/**
 * A game's lock, where its own status is shown (its page, its sheet): which
 * way, by whom and when, and the message, which everyone may read. Nothing
 * when it isn't locked.
 */
export function LockNote({ game, now }: { game: Game; now: number }) {
  const session = useSession().data
  const note = lockNote(game, session?.kind === 'signed_in' ? session.actor : null, now)
  if (!note) return null
  return (
    <div>
      <p className="font-medium">
        <Lock aria-hidden className="mr-1 inline size-4 align-[-0.125em]" />
        {note.text}
      </p>
      {note.message && <p className="break-words">“{note.message}”</p>}
    </div>
  )
}
