// Not a test: a camera. Each screen in each sign-in state, saved for a person
// (or an agent) to look at. Add a screen here when you build one.
import { test } from '@playwright/test'
import { signIn } from './fixtures.ts'

const SCREENS = [
  { name: 'hub', path: '/app/' },
  { name: 'hub-game-open', path: '/app/?game=M0003' },
  { name: 'hub-not-monitored-open', path: '/app/?game=M0101' },
  { name: 'machines', path: '/app/machines' },
  { name: 'machines-search', path: '/app/machines?q=mars' },
  { name: 'machines-no-match', path: '/app/machines?q=xyzzy' },
  { name: 'machine-abandoned', path: '/app/m/M0003' },
  { name: 'machine-unreachable', path: '/app/m/M0008' },
  { name: 'machine-unknown', path: '/app/m/NOPE' },
  { name: 'not-found', path: '/app/no-such-screen' },
  { name: 'states', path: '/app/_states' },
]

for (const screen of SCREENS) {
  test(screen.name, async ({ page, context }, info) => {
    // A whole page in one image. Not `fullPage`: Chromium captures that without
    // resizing the viewport, so the bottom navigation bar (pinned to the
    // viewport's bottom) would be drawn across the middle of a long page.
    // Making the viewport as tall as the page puts it at the real bottom.
    const shot = async (state: string) => {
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
