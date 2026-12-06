import { ChevronDown } from 'lucide-react'
import { Link } from 'react-router'
import { Button } from '@/components/ui/button'
import { gamePath } from '@/domain/games'
import { looseEndsSummary, looseEndText, plugInPath, type LooseEnd } from '@/domain/looseEnds'
import { cn } from '@/lib/utils'

/**
 * Loose ends, at the top of Outlets: where the floor map and the outlets
 * disagree, summed up in a line and opened for the list, each with what
 * fixes it for someone who can change outlets (`canChange`). Nothing at all
 * when they agree. `startOpen` is for the states gallery.
 */
export function LooseEnds({ ends, canChange, startOpen = false }: { ends: readonly LooseEnd[]; canChange: boolean; startOpen?: boolean }) {
  if (ends.length === 0) return null
  return (
    // Closed until asked: games juice doesn't monitor on purpose stay on the list for good.
    <section aria-label="Loose ends" className="px-4 md:px-0">
      <details open={startOpen} className="group rounded-md border">
        <summary className="flex min-h-11 cursor-pointer items-center gap-2 px-3 py-2">
          <span className="font-semibold">Loose ends</span>
          <span className="min-w-0 flex-1 text-sm text-muted-foreground">{looseEndsSummary(ends)}</span>
          <ChevronDown aria-hidden className="size-5 shrink-0 text-muted-foreground group-open:rotate-180" />
        </summary>
        <p className="border-t px-3 py-2 text-sm text-muted-foreground">Where the floor map and the outlets disagree. A game juice isn’t meant to monitor stays here.</p>
        <ul className="divide-y border-t">
          {ends.map((end) => (
            <li key={end.kind === 'no_outlet' ? end.assetId : end.where} className="flex flex-wrap items-center gap-x-3 gap-y-1 px-3 py-2">
              <span className="min-w-48 flex-1">
                <span className={cn('block break-words font-medium', end.kind === 'unknown_game' && 'font-mono')}>
                  {/* A game on an outlet is a juice game, with a page; one on no outlet has none yet. */}
                  {end.kind === 'not_on_map' ? (
                    <Link to={gamePath(end.assetId)} className="underline underline-offset-4">
                      {end.name}
                    </Link>
                  ) : end.kind === 'unknown_game' ? (
                    end.label
                  ) : (
                    end.name
                  )}
                </span>
                <span className="block text-sm text-muted-foreground">{looseEndText(end)}</span>
              </span>
              <LooseEndFix end={end} canChange={canChange} />
            </li>
          ))}
        </ul>
      </details>
    </section>
  )
}

function LooseEndFix({ end, canChange }: { end: LooseEnd; canChange: boolean }) {
  switch (end.kind) {
    case 'no_outlet':
      return canChange ? (
        <Button asChild variant="outline">
          <Link to={plugInPath(end.assetId)} aria-label={`Plug in ${end.name}`}>
            Plug in
          </Link>
        </Button>
      ) : null
    case 'not_on_map':
      return (
        <span className="flex gap-2">
          <Button asChild variant="outline">
            <Link to={end.stripPath} aria-label={`The strip for ${end.name}`}>
              Its strip
            </Link>
          </Button>
          {canChange && (
            <Button asChild variant="outline">
              <Link to="/floor-map/edit" aria-label={`Place ${end.name} on the map`}>
                Place on the map
              </Link>
            </Button>
          )}
        </span>
      )
    case 'unknown_game':
      return (
        <Button asChild variant="outline">
          <Link to={end.stripPath} aria-label={`The strip for ${end.where}`}>
            Its strip
          </Link>
        </Button>
      )
    default: {
      const unknown: never = end
      throw new Error(`unknown loose end: ${JSON.stringify(unknown)}`)
    }
  }
}
