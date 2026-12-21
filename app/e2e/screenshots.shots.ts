// Not a test: a camera. Each screen in each sign-in state, saved for a person
// (or an agent) to look at. Add a screen here when you build one.
import { expect, test } from '@playwright/test'
import { signIn } from './fixtures.ts'

const SCREENS = [
  { name: 'hub', path: '/' },
  { name: 'hub-game-open', path: '/?game=M0021' },
  { name: 'hub-not-monitored-open', path: '/?game=M0025' },
  { name: 'games', path: '/games' },
  { name: 'games-search', path: '/games?q=star' },
  { name: 'games-no-match', path: '/games?q=xyzzy' },
  { name: 'game-abandoned', path: '/m/M0021' },
  { name: 'game-unreachable', path: '/m/M0016' },
  { name: 'game-unknown', path: '/m/NOPE' },
  { name: 'floor-map-edit', path: '/floor-map/edit' },
  { name: 'outlets', path: '/outlets' },
  // double row, front half: Lightning No draw and Comet Abandoned (`--with-problems`).
  { name: 'strip', path: `/outlets/E2ESTRIP06${'0'.repeat(24)}` },
  // History of Pinball: unreachable (`--with-problems`).
  { name: 'strip-unreachable', path: `/outlets/E2ESTRIP02${'0'.repeat(24)}` },
  { name: 'strip-unknown', path: '/outlets/NOPE' },
  { name: 'plug-in', path: '/outlets/plug-in/M0025' },
  { name: 'calibration', path: '/calibration' },
  { name: 'calibrate-game', path: '/calibration/M0042' },
  // Godzilla: kept, discarded and forgotten sessions (tests/e2e/seed.py, CALIBRATED).
  { name: 'calibrate-game-labelled', path: '/calibration/M0018' },
  { name: 'calibrate-game-no-meter', path: '/calibration/M0037' },
  { name: 'not-found', path: '/no-such-screen' },
  { name: 'states', path: '/_states' },
]

for (const screen of SCREENS) {
  test(screen.name, async ({ page, context }, info) => {
    // A whole page in one image. Not `fullPage`: Chromium captures that without
    // resizing the viewport, so the bottom navigation bar (pinned to the
    // viewport's bottom) would be drawn across the middle of a long page.
    // Making the viewport as tall as the page puts it at the real bottom.
    const shot = async (state: string) => {
      // Not while a read is still on its way: the screen as it is once loaded.
      await expect(page.getByText(/^Loading /)).toHaveCount(0)
      // A power graph loads its code after the page around it, then reads: once it has, it says a time.
      const graph = page.getByRole('region', { name: 'Power' })
      if (await graph.count()) {
        await expect(graph.getByRole('button', { name: /live/i })).toBeEnabled()
        await expect(graph.getByText('Reading…')).toHaveCount(0)
      }
      const viewport = page.viewportSize()
      if (!viewport) throw new Error('screenshots need a fixed viewport')
      const height = await page.evaluate(() => document.documentElement.scrollHeight)
      await page.setViewportSize({ width: viewport.width, height: Math.max(height, viewport.height) })
      await page.screenshot({ path: `screenshots/${info.project.name}/${screen.name}--${state}.png`, animations: 'disabled' })
      await page.setViewportSize(viewport)
    }

    await page.goto(screen.path)
    await page.getByRole('link', { name: 'Sign in' }).first().waitFor()
    await shot('visitor')

    await signIn(page)
    await page.goto(screen.path)
    await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).waitFor()
    await shot('signed-in')
    await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).click()
    await page.getByRole('menu', { name: /^Settings/ }).waitFor()
    await shot('signed-in-menu')
    await page.keyboard.press('Escape')

    await context.clearCookies()
    await page.goto(screen.path)
    await page.getByRole('link', { name: 'Sign in again' }).first().waitFor()
    await shot('session-ended')
  })
}
