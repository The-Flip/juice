import { useQueryClient } from '@tanstack/react-query'
import { Button } from '@/components/ui/button'
import { describeLoadError } from '@/api/client'

/**
 * A read that failed: what happened, and a way to try again. While retrying,
 * says so. Retry asks again for everything on screen, not just this read:
 * when juice is unreachable the shell and the screen both say so, and either
 * Retry has to clear both.
 */
export function LoadError({ error, retrying }: { error: unknown; retrying: boolean }) {
  const queryClient = useQueryClient()
  return (
    <div role="alert" className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b px-4 py-3">
      <p className="font-medium">{retrying ? 'Trying juice again…' : describeLoadError(error)}</p>
      <Button variant="outline" onClick={() => void queryClient.refetchQueries({ type: 'active' })} disabled={retrying}>
        {retrying ? 'Retrying…' : 'Retry'}
      </Button>
    </div>
  )
}
