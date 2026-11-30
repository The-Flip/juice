// Machines as the Machines spoke lists them.
import type { Machine } from '@/api/schema'

// FlipFix's rule (`strip_leading_articles`). FlipFix applies it to the machine's
// model name and juice only has the machine's own name, so the two lists can
// differ where those differ ("Pokemon (Premium)").
const LEADING_ARTICLE = /^(The|A|An)\s+/i

/** The name a machine is filed under: "The Addams Family" under A. */
export function sortName(name: string): string {
  return name.replace(LEADING_ARTICLE, '') || name
}

const byWords = new Intl.Collator('en', { sensitivity: 'base' })

/** A–Z by sort name; machines with the same name by asset tag, so the order is stable. */
export function machinesByName(machines: readonly Machine[]): Machine[] {
  return [...machines].sort(
    (a, b) => byWords.compare(sortName(a.name), sortName(b.name)) || byWords.compare(a.asset_id, b.asset_id),
  )
}

/** Which way a lock holds the machine, or null when it is not locked. */
export function lockLabel(lockMode: Machine['lock_mode']): string | null {
  switch (lockMode) {
    case 'on':
      return 'Locked on'
    case 'off':
      return 'Locked off'
    case null:
      return null
    default: {
      const unknown: never = lockMode
      throw new Error(`unknown lock mode: ${String(unknown)}`)
    }
  }
}

export function machineCount(count: number): string {
  if (count === 0) return 'No machines'
  return count === 1 ? '1 machine' : `${count} machines`
}
