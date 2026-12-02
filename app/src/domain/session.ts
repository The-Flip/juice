// Who is looking at the app, in the words of api_v2.md §8 and IA §3.
import type { Me } from '@/api/schema'

/**
 * A visitor never signed in here. A session that has `ended` was signed in on
 * this browser and no longer is: the cookie expired or the server forgot it.
 * The two look identical to `/api/v2/me` (both anonymous); the difference is
 * whether this browser remembers having been signed in, and it matters because
 * an ended session must be loud (user_needs.md §4.7) and a visitor must not be
 * nagged.
 *
 * Known false alarm while v1 still serves `/`: signing out from the v1
 * dashboard doesn't clear this browser's memory, so the next visit to the app
 * says the session ended. It goes when v1 does.
 */
export type Session =
  | { kind: 'visitor' }
  | { kind: 'signed_in'; name: string; actor: string | null; canControlPower: boolean }
  | { kind: 'ended' }

export function sessionFrom(me: Me, wasSignedIn: boolean): Session {
  switch (me.audience) {
    case 'anonymous':
      return wasSignedIn ? { kind: 'ended' } : { kind: 'visitor' }
    case 'authenticated':
    case 'control_power':
      return {
        kind: 'signed_in',
        name: me.name || 'Signed in',
        // What the server puts in a command's `actor` for this person (email,
        // else name), so the app can tell their command from someone else's.
        actor: me.email || me.name || null,
        canControlPower: me.capabilities.includes('control_power'),
      }
    default: {
      const unhandled: never = me.audience
      throw new Error(`unknown audience: ${String(unhandled)}`)
    }
  }
}

/**
 * Whether this browser should go on remembering it was signed in. An ended
 * session keeps the memory, so the banner stays until someone signs in again
 * or signs out; only the sign-out link forgets it.
 */
export function staysRemembered(session: Session): boolean {
  switch (session.kind) {
    case 'signed_in':
    case 'ended':
      return true
    case 'visitor':
      return false
    default: {
      const unhandled: never = session
      throw new Error(`unknown session: ${JSON.stringify(unhandled)}`)
    }
  }
}

/** `/login`, returning to `here` (a full path, including the app's /app/ base). */
export function signInHref(here: string): string {
  return `/login?next=${encodeURIComponent(here)}`
}

/** `/logout`, returning to `here`. */
export function signOutHref(here: string): string {
  return `/logout?next=${encodeURIComponent(here)}`
}
