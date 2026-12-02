// `npm run screenshots`: every screen at phone and tablet size, logged out and
// in, into screenshots/ (gitignored). Same servers as the e2e run.
import { defineConfig, devices } from '@playwright/test'
import e2e from './playwright.config.ts'

export default defineConfig({
  ...e2e,
  testMatch: 'screenshots.shots.ts',
  testIgnore: [],
  retries: 0,
  projects: [
    { name: 'phone', use: { ...devices['Pixel 7'], viewport: { width: 390, height: 844 } } },
    { name: 'tablet', use: { ...devices['Desktop Chrome'], viewport: { width: 1024, height: 768 }, hasTouch: true } },
  ],
})
