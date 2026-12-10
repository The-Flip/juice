import type { ReactNode } from 'react'
import { useLocation } from 'react-router'
import { useSession } from '@/api/me'
import { Button } from '@/components/ui/button'
import { signInHref } from '@/domain/session'

/**
 * Calibration's screens are for those who can control power
 * (docs/app-v2/calibration.md): anyone else is told so, and nothing is read
 * for them, since juice would refuse it.
 */
export function CalibrationGate({ children }: { children: ReactNode }) {
  const session = useSession().data
  const here = useLocation()
  switch (session?.kind) {
    case undefined:
      return null
    case 'signed_in':
      return session.canControlPower ? children : <p className="px-4 md:px-0">Calibration is for those who can control power.</p>
    case 'visitor':
    case 'ended':
      return (
        <div className="flex flex-col items-start gap-3 px-4 md:px-0">
          <p>Sign in to see calibration.</p>
          <Button asChild>
            <a href={signInHref(here.pathname)}>Sign in</a>
          </Button>
        </div>
      )
    default: {
      const unknown: never = session
      throw new Error(`unknown session: ${JSON.stringify(unknown)}`)
    }
  }
}
