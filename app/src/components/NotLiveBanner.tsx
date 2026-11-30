import { cn } from '@/lib/utils'

/**
 * Says so while the live stream is down: what's on screen may be out of date.
 * Always mounted, empty when live, so a screen reader announces the change.
 */
export function NotLiveBanner({ down }: { down: boolean }) {
  return (
    // <output> is a status region: announced when its text changes.
    <output
      className={cn('block', down && 'border-b border-notice-border bg-notice px-4 py-2 font-medium text-notice-foreground')}
    >
      {down && 'Not live — reconnecting…'}
    </output>
  )
}
