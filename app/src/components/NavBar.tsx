import { Gamepad2, House, PlugZap, type LucideIcon } from 'lucide-react'
import { Link, useMatch } from 'react-router'
import { useSession } from '@/api/me'

/**
 * Navigation, along the bottom of every screen within thumb reach (IA §1).
 * Home is always here, first; spokes join it as they are built. A spoke stays
 * lit on the pages under it: a game's page is under Games, a strip's under
 * Outlets. Outlets are wiring, which a visitor is never shown, so their
 * button is there only for someone signed in. Its height is `--nav-bar` in
 * src/index.css: change one, change the other. A button always goes to the
 * top of its page, even the page already showing: the way back up from far
 * down a list.
 */
export function NavBar() {
  const home = useMatch('/')
  const games = useMatch('/games')
  const game = useMatch('/m/:assetId')
  const outlets = useMatch('/outlets')
  const strip = useMatch('/outlets/:deviceId')
  const signedIn = useSession().data?.kind === 'signed_in'
  return (
    <nav
      aria-label="Main"
      className="sticky bottom-0 z-40 flex border-t bg-background pb-[env(safe-area-inset-bottom)]"
    >
      <Item to="/" icon={House} label="Home" current={home !== null} />
      <Item to="/games" icon={Gamepad2} label="Games" current={games !== null || game !== null} />
      {signedIn && <Item to="/outlets" icon={PlugZap} label="Outlets" current={outlets !== null || strip !== null} />}
    </nav>
  )
}

function Item({ to, icon: Icon, label, current }: { to: string; icon: LucideIcon; label: string; current: boolean }) {
  // Another page arrives at its top by itself (the shell); this one has to be taken there.
  const showing = useMatch(to) !== null
  return (
    <Link
      to={to}
      onClick={(event) => {
        // A click that opens it in another tab leaves this one where it is.
        const elsewhere = event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey
        if (showing && !elsewhere) window.scrollTo(0, 0)
      }}
      aria-current={current ? 'page' : undefined}
      className="flex min-h-14 flex-1 flex-col items-center justify-center gap-0.5 text-sm text-muted-foreground aria-[current=page]:font-semibold aria-[current=page]:text-foreground"
    >
      <Icon aria-hidden className="size-6" />
      {label}
    </Link>
  )
}
