// Who is looking (`GET /api/v2/me`), as a Session.
import { useQuery } from '@tanstack/react-query'
import type { Me } from '@/api/schema'
import { getJson } from '@/api/client'
import { sessionFrom, staysRemembered, type Session } from '@/domain/session'

const REMEMBER_KEY = 'juice.signedIn'

/** Whether this browser has been signed in, so an ended session can be told from a visitor. */
export function rememberSignedIn(signedIn: boolean) {
  try {
    if (signedIn) localStorage.setItem(REMEMBER_KEY, '1')
    else localStorage.removeItem(REMEMBER_KEY)
  } catch {
    // Storage blocked (a locked-down browser): an ended session will then read
    // as a visitor. Losing the banner is better than failing to load at all.
  }
}

function wasSignedIn(): boolean {
  try {
    return localStorage.getItem(REMEMBER_KEY) === '1'
  } catch {
    return false
  }
}

/**
 * How often to ask again. The front-desk tablet stays open and focused all
 * day, so neither a reload nor a refocus will ever notice its session ending;
 * without this it would keep showing a name and Sign out until a power button
 * answered 401. One small request every few minutes is the cost.
 */
const RECHECK_MS = 5 * 60_000

async function fetchSession(): Promise<Session> {
  const me = await getJson<Me>('/api/v2/me')
  const session = sessionFrom(me, wasSignedIn())
  rememberSignedIn(staysRemembered(session))
  return session
}

export function useSession() {
  return useQuery({ queryKey: ['me'], queryFn: fetchSession, refetchInterval: RECHECK_MS })
}
