import { useId, type ReactNode } from 'react'
import { useGameEvents } from '@/api/events'
import { useSession } from '@/api/me'
import { recentEntries, recentLoadProblem, whenText, type RecentEntry } from '@/domain/events'
import { useNow } from '@/lib/useNow'
import { cn } from '@/lib/utils'

/**
 * Who did what to this game recently (IA §4 "Game" item 3). Signed in
 * only: every entry names someone, and juice refuses visitors the audit log.
 */
export function RecentEvents({ assetId }: { assetId: string }) {
  const session = useSession().data
  const me = session?.kind === 'signed_in' ? session : null
  const events = useGameEvents(assetId, me !== null)
  const now = useNow()
  if (!me) return null
  // One section throughout, so what a screen reader is on isn't replaced when the list arrives.
  return (
    <Recently>
      {/* A read again that failed is said above what was read before: it may be out of date. */}
      {events.isError && <p className="text-muted-foreground">{recentLoadProblem(events.error)}</p>}
      {events.data ? (
        <RecentList entries={recentEntries(events.data.events, me.actor)} now={now} />
      ) : (
        !events.isError && <p className="text-muted-foreground">Loading…</p>
      )}
    </Recently>
  )
}

/** The entries, newest first, or that there are none. Also drawn by /_states, inside `Recently`. */
export function RecentList({ entries, now }: { entries: RecentEntry[]; now: number }) {
  if (entries.length === 0) return <p className="text-muted-foreground">Nothing switched yet.</p>
  return (
    <ul className="divide-y">
      {entries.map((entry) => (
        <li key={entry.key} className="flex items-baseline justify-between gap-3 py-2">
          {/* min-w-0 and break-words: a lock's message may have nowhere to wrap, and must not push the time off the row. */}
          <span className={cn('min-w-0 break-words', entry.tone === 'problem' && 'font-medium text-destructive')}>{entry.text}</span>
          <span className="shrink-0 text-sm text-muted-foreground">{whenText(entry.at, now)}</span>
        </li>
      ))}
    </ul>
  )
}

/** The section and its heading. */
export function Recently({ children }: { children: ReactNode }) {
  const heading = useId()
  return (
    <section aria-labelledby={heading} className="space-y-1">
      <h2 id={heading} className="text-lg font-semibold">
        Recently
      </h2>
      {typeof children === 'string' ? <p className="text-muted-foreground">{children}</p> : children}
    </section>
  )
}
