import { Suspense, lazy, type ComponentType } from 'react'
import type { StripMoment } from './PowerGraph'

// The graphs and ECharts load only on a page that shows one: they are as big
// as the rest of the app. A chunk that won't load (a tab left open across a
// deploy) says so in place of the graph rather than blanking the page.
function loaded<P extends object>(pick: (module: typeof import('./PowerGraph')) => ComponentType<P>) {
  return lazy(
    (): Promise<{ default: ComponentType<P> }> =>
      import('./PowerGraph').then(
        (module) => ({ default: pick(module) }),
        (error: unknown) => ({
          default: () => (
            <section aria-label="Power">
              <p className="text-destructive">Couldn’t load the graph ({String(error)}). Reload the page to try again.</p>
            </section>
          ),
        }),
      ),
  )
}

const PowerGraph = loaded((module) => module.default)
const StripPowerGraph = loaded((module) => module.StripPowerGraph)

const loading = (
  <section aria-label="Power" className="flex h-56 items-center justify-center text-muted-foreground">
    Loading the graph…
  </section>
)

export function LazyPowerGraph(props: { assetId: string; name: string }) {
  return (
    <Suspense fallback={loading}>
      <PowerGraph {...props} />
    </Suspense>
  )
}

export function LazyStripPowerGraph(props: {
  deviceId: string
  name: string
  outlets: ReadonlyMap<number, string | null>
  onMoment: (moment: StripMoment) => void
}) {
  return (
    <Suspense fallback={loading}>
      <StripPowerGraph {...props} />
    </Suspense>
  )
}
