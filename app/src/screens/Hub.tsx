/** The hub (`/`), IA §3. Needs attention, open and close, and the floor arrive in later steps. */
export function Hub() {
  return (
    <main className="px-4 py-6">
      {/* Not shown: the header already says "juice", but a screen reader still needs the page's heading. */}
      <h1 className="sr-only">Home</h1>
      <p className="rounded-md border border-dashed p-4 text-muted-foreground">The floor will appear here.</p>
    </main>
  )
}
