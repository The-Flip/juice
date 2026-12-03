import { Gamepad2, House, type LucideIcon } from 'lucide-react'
import { Link, useMatch } from 'react-router'

/**
 * Navigation, along the bottom of every screen within thumb reach (IA §1).
 * Home is always here, first; spokes join it as they are built. A spoke stays
 * lit on the pages under it: a machine's page is under Machines. Its height
 * is `--nav-bar` in src/index.css: change one, change the other.
 */
export function NavBar() {
  const home = useMatch('/')
  const machines = useMatch('/machines')
  const machine = useMatch('/m/:assetId')
  return (
    <nav
      aria-label="Main"
      className="sticky bottom-0 z-40 flex border-t bg-background pb-[env(safe-area-inset-bottom)]"
    >
      <Item to="/" icon={House} label="Home" current={home !== null} />
      <Item to="/machines" icon={Gamepad2} label="Machines" current={machines !== null || machine !== null} />
    </nav>
  )
}

function Item({ to, icon: Icon, label, current }: { to: string; icon: LucideIcon; label: string; current: boolean }) {
  return (
    <Link
      to={to}
      aria-current={current ? 'page' : undefined}
      className="flex min-h-14 flex-1 flex-col items-center justify-center gap-0.5 text-sm text-muted-foreground aria-[current=page]:font-semibold aria-[current=page]:text-foreground"
    >
      <Icon aria-hidden className="size-6" />
      {label}
    </Link>
  )
}
