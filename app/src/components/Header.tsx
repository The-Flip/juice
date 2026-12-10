import { Activity, History, LogIn, LogOut, Map as MapIcon, Settings } from 'lucide-react'
import { Link } from 'react-router'
import { Button } from '@/components/ui/button'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import type { Session } from '@/domain/session'

type Props = {
  /** Undefined while loading, or when it could not be loaded: then no sign-in control is shown. */
  session: Session | undefined
  signInHref: string
  signOutHref: string
  onSignOut: () => void
}

/** On every screen: "juice" on the left, the sign-in state on the right. Navigation is the bar at the bottom. */
export function Header({ session, signInHref, signOutHref, onSignOut }: Props) {
  return (
    <header className="flex min-h-14 items-center gap-2 border-b py-1 pr-2 pl-4">
      <span className="text-xl font-semibold tracking-tight">juice</span>
      <div className="ml-auto flex items-center">
        {session && <SignInState session={session} signInHref={signInHref} signOutHref={signOutHref} onSignOut={onSignOut} />}
      </div>
    </header>
  )
}

function SignInState({ session, signInHref, signOutHref, onSignOut }: Props & { session: Session }) {
  switch (session.kind) {
    case 'signed_in':
      return (
        // Not modal: a menu button doesn't hide the page from screen readers
        // (WAI-ARIA menu button pattern); a tap outside still closes it.
        <DropdownMenu modal={false}>
          <DropdownMenuTrigger asChild>
            {/* Only a gear on screen; the name tells a screen reader who is signed in. */}
            <Button variant="ghost" size="icon" aria-label={`Settings, signed in as ${session.name}`}>
              <Settings aria-hidden className="size-6" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuLabel className="break-words">{session.name}</DropdownMenuLabel>
            <DropdownMenuSeparator />
            {/* Rare, and only for those who can control power: here rather than in the bottom bar. */}
            {session.canControlPower && (
              <>
                <DropdownMenuItem asChild>
                  <Link to="/floor-map/edit">
                    <MapIcon aria-hidden />
                    Edit floor map
                  </Link>
                </DropdownMenuItem>
                <DropdownMenuItem asChild>
                  <Link to="/calibration">
                    <Activity aria-hidden />
                    Calibration
                  </Link>
                </DropdownMenuItem>
                <DropdownMenuSeparator />
              </>
            )}
            {/* v1, at /old/, still has usage, air and the event log: a plain link, since it leaves the app. */}
            <DropdownMenuItem asChild>
              <a href="/old/">
                <History aria-hidden />
                Old Juice version
              </a>
            </DropdownMenuItem>
            <DropdownMenuSeparator />
            {/* Sign out stays the last item as the menu grows. */}
            <DropdownMenuItem asChild>
              <a href={signOutHref} onClick={onSignOut}>
                <LogOut aria-hidden />
                Sign out
              </a>
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      )
    case 'visitor':
    case 'ended':
      return (
        <Button asChild>
          <a href={signInHref}>
            <LogIn aria-hidden />
            Sign in
          </a>
        </Button>
      )
    default: {
      const unhandled: never = session
      throw new Error(`unknown session: ${JSON.stringify(unhandled)}`)
    }
  }
}
