import { Button } from '@/components/ui/button'

/** A session that ended is loud, with a one-tap way back (app/CLAUDE.md, "Public vs signed in"). */
export function SessionEndedBanner({ signInHref }: { signInHref: string }) {
  return (
    <section
      aria-label="Session ended"
      className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-notice-border bg-notice px-4 py-3 text-notice-foreground"
    >
      <p className="font-medium">Your session ended. Sign in again to control machines.</p>
      <Button asChild>
        <a href={signInHref}>Sign in again</a>
      </Button>
    </section>
  )
}
