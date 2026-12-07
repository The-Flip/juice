import path from 'node:path'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig, loadEnv } from 'vite'

// The app is served at / and v1 at /old/ (docs/app-v2/technology.md §3.6).
// In development every server path is proxied to a real juice server, by
// default the seeded fixture (tests/e2e/serve.py on :8150). Proxying /login and
// /logout too keeps the session cookie on the page's own origin, and /old
// reaches v1 from the app's link to it.
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const target = env.JUICE_TARGET || 'http://127.0.0.1:8150'
  const toJuice = {
    target,
    changeOrigin: true,
    // SSE: no timeout on an idle stream.
    timeout: 0,
    proxyTimeout: 0,
  }

  return {
    base: '/',
    plugins: [react(), tailwindcss()],
    resolve: {
      alias: { '@': path.resolve(import.meta.dirname, './src') },
    },
    server: {
      proxy: {
        '/api': toJuice,
        '/login': toJuice,
        '/logout': toJuice,
        '/callback': toJuice,
        '/old': toJuice,
      },
    },
    test: {
      environment: 'jsdom',
      globals: true,
      include: ['src/**/*.test.{ts,tsx}'],
      setupFiles: ['src/test-setup.ts'],
      // A quarter of the cores locally, not all but one: each worker is a
      // jsdom, and the machine should stay usable while they run (and the
      // stop hook runs them often). `--maxWorkers` overrides.
      maxWorkers: process.env.CI ? undefined : '25%',
    },
  }
})
