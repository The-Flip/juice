import { useLayoutEffect, useRef } from 'react'
import { Outlet, useHref, useLocation, useNavigationType } from 'react-router'
import { rememberSignedIn, useSession } from '@/api/me'
import { Header } from '@/components/Header'
import { LoadError } from '@/components/LoadError'
import { NavBar } from '@/components/NavBar'
import { NotLiveBanner } from '@/components/NotLiveBanner'
import { SessionEndedBanner } from '@/components/SessionEndedBanner'
import { signInHref, signOutHref } from '@/domain/session'
import { useConnection } from '@/floor/store'
import { useFloorStream } from '@/floor/useFloorStream'

/**
 * Every screen: the header, then the session-ended banner or a load error and
 * the not-live banner, then the screen. The shell keeps the live stream open.
 */
export function Shell() {
  const session = useSession()
  useFloorStream()
  const connection = useConnection()
  const location = useLocation()
  // The full path, base path included: /login and /logout send the browser back here.
  const here = useHref(location)
  useTopOnArrival(location.pathname)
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
      <NotLiveBanner down={connection === 'down'} />
      <div className="flex-1">
        <Outlet />
      </div>
      <NavBar />
    </div>
  )
}

/**
 * A tap that leads to another page arrives at its top, so it's clear which
 * page this is; the browser would otherwise keep the last page's place.
 * The browser's back or forward leaves the place to the browser (a page's own
 * "‹ Outlets" link is a new visit, and arrives at the top), and the same page
 * with something else in its address (a sheet opened) stays where it is.
 */
function useTopOnArrival(pathname: string) {
  const navigationType = useNavigationType()
  // The page last shown, not just the navigation type: a sheet opened after going back is a new visit to the same page, and must not scroll.
  const shown = useRef(pathname)
  useLayoutEffect(() => {
    if (shown.current === pathname) return
    shown.current = pathname
    if (navigationType !== 'POP') window.scrollTo(0, 0)
  }, [pathname, navigationType])
}
