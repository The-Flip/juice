import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { createBrowserRouter, RouterProvider } from 'react-router'
import { isJuiceAnswer } from './api/client'
import { routes } from './routes'
import './index.css'

// One quick retry, so a blip doesn't put an error on screen, but a dead server
// is reported within a couple of seconds rather than TanStack's default ~7.
// juice's own answers (4xx: "no machine with asset id …") won't change on a retry.
const queryClient = new QueryClient({
  defaultOptions: {
    queries: { retry: (failures, error) => failures < 1 && !isJuiceAnswer(error) },
  },
})
// Routes are written without the base path; the router adds it (app/CLAUDE.md).
const router = createBrowserRouter(routes, { basename: import.meta.env.BASE_URL })

const root = document.getElementById('root')
if (!root) throw new Error('index.html has no #root')

createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
)
