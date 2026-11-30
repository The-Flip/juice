import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { createBrowserRouter, RouterProvider } from 'react-router'
import { routes } from './routes'
import './index.css'

// One quick retry, so a blip doesn't put an error on screen, but a dead server
// is reported within a couple of seconds rather than TanStack's default ~7.
const queryClient = new QueryClient({ defaultOptions: { queries: { retry: 1 } } })
// Routes are written without /app/; the base path adds it (app/CLAUDE.md).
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
