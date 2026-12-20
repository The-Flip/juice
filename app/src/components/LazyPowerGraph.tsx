import { Suspense, lazy } from 'react'

// The graph and ECharts load only on a page that shows one: they are as big as
// the rest of the app. A chunk that won't load (a tab left open across a
// deploy) says so in place of the graph rather than blanking the page.
const PowerGraph = lazy(() =>
  import('./PowerGraph').catch((error: unknown) => ({
    default: () => (
      <section aria-label="Power">
        <p className="text-destructive">Couldn’t load the graph ({String(error)}). Reload the page to try again.</p>
      </section>
    ),
  })),
)

export function LazyPowerGraph(props: { assetId: string; name: string }) {
  return (
    <Suspense
      fallback={
        <section aria-label="Power" className="flex h-56 items-center justify-center text-muted-foreground">
          Loading the graph…
        </section>
      }
    >
      <PowerGraph {...props} />
    </Suspense>
  )
}
