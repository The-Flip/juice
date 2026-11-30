// Rendering the app at a path, for component tests: the real routes, a fresh
// query cache and no retries, with `fetch` stubbed by the test.
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render } from '@testing-library/react'
import { createMemoryRouter, RouterProvider } from 'react-router'
import { vi } from 'vitest'
import { routes } from './routes'

export function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } })
}

/**
 * Stubs `fetch` with `answer` for every request but the live stream, which
 * connects and then says nothing until it is aborted, as a quiet one would.
 * Tests about the stream itself stub it in full (src/floor/live.test.tsx).
 */
export function stubServer(answer: typeof fetch) {
  const server = vi.fn<typeof fetch>((input, init) => {
    if (String(input) !== '/api/v2/stream') return answer(input, init)
    return new Promise((_, reject) =>
      init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError'))),
    )
  })
  vi.stubGlobal('fetch', server)
  return server
}

export function renderAt(path: string) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const router = createMemoryRouter(routes, { initialEntries: [path] })
  return render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  )
}
