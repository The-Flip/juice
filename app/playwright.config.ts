// End-to-end tests for the v2 app, against a real juice server: the seeded
// fixture (tests/e2e/serve.py, dev auth) behind the Vite dev server, exactly
// as `npm run dev` runs it. No fake data.
import { defineConfig, devices } from '@playwright/test'

export const JUICE_PORT = 8161
export const APP_PORT = 5181

const PHONE = { ...devices['Pixel 7'], viewport: { width: 390, height: 844 } }

export default defineConfig({
  testDir: './e2e',
  testMatch: '*.spec.ts',
  testIgnore: 'screenshots.shots.ts',
  fullyParallel: true,
  // A quarter of the cores locally, not Playwright's half: each worker is a
  // browser, and half of a workstation's cores leaves it unusable while the
  // suite runs. `--workers` overrides; CI's runners are small, so its default.
  workers: process.env.CI ? undefined : '25%',
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 2 : 0,
  reporter: 'list',
  use: {
    baseURL: `http://127.0.0.1:${APP_PORT}`,
    trace: 'on-first-retry',
  },
  projects: [
    { name: 'phone', testIgnore: ['bulk.spec.ts', 'relabel.spec.ts', 'editor.spec.ts'], use: PHONE },
    // All on and All off switch the whole floor: after everything else is done with it.
    { name: 'bulk', testMatch: 'bulk.spec.ts', dependencies: ['phone'], use: PHONE },
    // Moving games between outlets rewrites the labels every screen reads: after the rest, and it puts them back.
    { name: 'relabel', testMatch: 'relabel.spec.ts', dependencies: ['bulk'], use: PHONE },
    // The editor saves the one layout every map reads: last of all, and it puts it back.
    { name: 'editor', testMatch: 'editor.spec.ts', dependencies: ['relabel'], use: PHONE },
  ],
  webServer: [
    {
      command: `uv run python -m tests.e2e.serve --port ${JUICE_PORT} --interactive --with-problems`,
      cwd: '..',
      url: `http://127.0.0.1:${JUICE_PORT}/api/v2/me`,
      timeout: 120_000, // uv cold start + fixture seed
      // Never reuse: a server left on this port from another checkout would be
      // tested in place of this one's, silently. A busy port fails loudly instead.
      reuseExistingServer: false,
      stdout: 'pipe',
    },
    {
      // --bypass-lock: Vite 8 otherwise refuses to start beside your own `npm run dev`.
      command: `npx vite --port ${APP_PORT} --strictPort --host 127.0.0.1 --bypass-lock`,
      env: { JUICE_TARGET: `http://127.0.0.1:${JUICE_PORT}` },
      url: `http://127.0.0.1:${APP_PORT}/`,
      reuseExistingServer: false,
    },
  ],
})
