import { Gamepad2, House, type LucideIcon } from 'lucide-react'
import { NavLink } from 'react-router'

/**
 * Navigation, along the bottom of every screen within thumb reach (IA §1).
 * Home is always here, first; spokes join it as they are built.
 */
export function NavBar() {
  return (
    <nav
      aria-label="Main"
      className="sticky bottom-0 z-40 flex border-t bg-background pb-[env(safe-area-inset-bottom)]"
    >
      <Item to="/" icon={House} label="Home" />
      <Item to="/machines" icon={Gamepad2} label="Machines" />
    </nav>
  )
}

function Item({ to, icon: Icon, label }: { to: string; icon: LucideIcon; label: string }) {
  return (
    <NavLink
      to={to}
      end
      className="flex min-h-14 flex-1 flex-col items-center justify-center gap-0.5 text-sm text-muted-foreground aria-[current=page]:font-semibold aria-[current=page]:text-foreground"
    >
      <Icon aria-hidden className="size-6" />
      {label}
    </NavLink>
  )
}
