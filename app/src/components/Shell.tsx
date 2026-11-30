import { Outlet, useHref, useLocation } from 'react-router'
import { rememberSignedIn, useSession } from '@/api/me'
import { Header } from '@/components/Header'
import { LoadError } from '@/components/LoadError'
import { NavBar } from '@/components/NavBar'
import { SessionEndedBanner } from '@/components/SessionEndedBanner'
import { signInHref, signOutHref } from '@/domain/session'

/** Every screen: the header, then the session-ended banner or a load error, then the screen. */
export function Shell() {
  const session = useSession()
  const location = useLocation()
  // The full path, /app/ included: /login and /logout send the browser back here.
  const here = useHref(location)
  // A retry of a load that never succeeded goes back to `pending` (TanStack
  // Query v5 clears the error), so keep the error up while it runs rather than
  // letting it blink away and back.
  const failed = session.isError || (session.isPending && session.errorUpdateCount > 0)

  return (
    // A full-height column: the screen grows to fill it, so the navigation bar
    // (sticky, last) sits at the bottom of the viewport on a short screen and
    // stays there while a long one scrolls, without covering its end.
    <div className="flex min-h-dvh flex-col">
      <Header
        session={session.data}
        signInHref={signInHref(here)}
        signOutHref={signOutHref(here)}
        onSignOut={() => rememberSignedIn(false)}
      />
      {failed && <LoadError error={session.error} retrying={session.isFetching} />}
      {session.data?.kind === 'ended' && <SessionEndedBanner signInHref={signInHref(here)} />}
      <div className="flex-1">
        <Outlet />
      </div>
      <NavBar />
    </div>
  )
}
