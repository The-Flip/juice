import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// The game page's power graph (docs/app-v2/power_graphs.md). The drawing is a
// canvas; what a person reads off it is the row beneath, which is text.

function graph(page: Page) {
  return page.getByRole('region', { name: 'Power' })
}

function liveButton(page: Page) {
  return graph(page).getByRole('button', { name: /live/i })
}

test('a game’s page opens on its power now, live, for anyone', async ({ page }) => {
  await page.goto('/m/M0021')
  await expect(graph(page).getByRole('slider', { name: /Comet.*power/ })).toBeVisible()
  // The row beneath: the time on the left, the watts on the right.
  await expect(graph(page).getByText(/^\d{1,2}:\d{2}:\d{2} [AP]M$/)).toBeVisible()
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'true')
  await expectNoAxeViolations(page)
})

test('the other controls are behind •••, and Live goes back to now', async ({ page }) => {
  await page.goto('/m/M0021')
  const more = graph(page).getByRole('button', { name: 'More controls' })
  await expect(more).toHaveAttribute('aria-expanded', 'false')
  await more.click()
  await expect(more).toHaveAttribute('aria-expanded', 'true')

  await graph(page).getByRole('button', { name: '1 day' }).click()
  await expect(graph(page).getByRole('button', { name: '1 day' })).toHaveAttribute('aria-pressed', 'true')
  await expect(graph(page).getByText(/^Last \d+ min$/)).toBeVisible()

  await graph(page).getByRole('button', { name: 'Earlier' }).click()
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'false')
  // Away from now, the watts on the right are the average of what is in view.
  await expect(graph(page).getByText('average', { exact: true }).last()).toBeVisible()
  await expect(graph(page).getByRole('button', { name: 'Later' })).toBeEnabled()

  await liveButton(page).click()
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'true')
  await expectNoAxeViolations(page)
})

test('a day can be gone to by its date', async ({ page }) => {
  await page.goto('/m/M0021')
  await graph(page).getByRole('button', { name: 'More controls' }).click()
  const date = graph(page).getByLabel('Go to a day')
  // Two days ago: just after midnight, yesterday ends close enough to now to be live.
  const twoDaysAgo = new Date(Date.now() - 2 * 86_400_000).toLocaleDateString('en-CA', { timeZone: 'America/Chicago' })
  await date.fill(twoDaysAgo)
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'false')
  await expect(graph(page).getByText(/^(Mon|Tue|Wed|Thu|Fri|Sat|Sun), [A-Z][a-z]{2} \d{1,2}$/)).toBeVisible()
})

test('the keyboard moves the graph', async ({ page }) => {
  await page.goto('/m/M0021')
  await signIn(page)
  const drawing = graph(page).getByRole('slider', { name: /Comet.*power/ })
  await expect(drawing).toBeEnabled()
  await drawing.focus()
  await page.keyboard.press('ArrowLeft')
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'false')
  await page.keyboard.press('ArrowRight')
  await page.keyboard.press('ArrowRight')
  await expect(liveButton(page)).toHaveAttribute('aria-pressed', 'true')
})

test('back from a dropped stream, the graph reads what it missed', async ({ page, context }) => {
  await page.goto('/m/M0021')
  await expect(liveButton(page)).toBeEnabled()
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
  await context.setOffline(true)
  await expect(page.getByRole('status').filter({ hasText: 'Not live' })).toBeVisible()
  const read = page.waitForRequest((r) => r.url().includes('/power?'))
  await context.setOffline(false)
  await read
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
})

test('back from a dropped stream while a read is under way, it still reads what it missed', async ({ page, context }) => {
  // The stream stays down until let back; one read is held until let go.
  let streamDown = false
  await page.route('**/api/v2/stream*', (route) => (streamDown ? route.abort() : route.fallback()))
  let letGo = () => {}
  let hold = false
  await page.route('**/api/v2/machines/M0021/power?**', async (route) => {
    if (hold) {
      hold = false
      await new Promise<void>((resolve) => (letGo = resolve))
    }
    await route.fallback()
  })
  await page.goto('/m/M0021')
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
  streamDown = true
  await context.setOffline(true)
  await expect(page.getByRole('status').filter({ hasText: 'Not live' })).toBeVisible()
  await context.setOffline(false)
  // A read that starts while the stream is down: zooming out reads at a new step.
  hold = true
  const held = page.waitForRequest((r) => r.url().includes('/power?'))
  await graph(page).getByRole('slider', { name: /Comet.*power/ }).press('-')
  await held
  // The stream comes back while that read is still under way, and then it lands:
  // a read follows, for what was missed since the held one was asked.
  const after = page.waitForRequest((r) => r.url().includes('/power?'), { timeout: 20_000 })
  streamDown = false
  await expect(page.getByRole('status').filter({ hasText: 'Not live' })).toHaveCount(0, { timeout: 15_000 })
  letGo()
  await after
})

test('a graph that can’t be read says so, and tries again on its own', async ({ page }) => {
  let refuse = true
  await page.route('**/api/v2/machines/M0021/power?**', (route) =>
    refuse
      ? route.fulfill({ status: 503, json: { error: { code: 'busy', message: 'the server is busy' } } })
      : route.fallback(),
  )
  await page.goto('/m/M0021')
  await expect(graph(page).getByText(/Couldn’t read the graph .*Trying again in \d+ s/)).toBeVisible()
  refuse = false
  await expect(graph(page).getByText(/Couldn’t read the graph/)).toHaveCount(0, { timeout: 10_000 })
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
})

test('a graph whose code won’t load says so, and the rest of the page stays', async ({ page }) => {
  await page.route('**/src/components/PowerGraph.tsx*', (route) => route.abort())
  await page.goto('/m/M0021')
  await expect(graph(page).getByText(/Couldn’t load the graph/)).toBeVisible()
  await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
})

test('a visitor’s graph never asks what was done to the game: that names people', async ({ page }) => {
  const asked: string[] = []
  page.on('request', (r) => r.url().includes('/power-events') && asked.push(r.url()))
  await page.goto('/m/M0021')
  await expect(liveButton(page)).toBeEnabled()
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
  expect(asked.filter((url) => url.includes('since='))).toEqual([])
})

test('signed in, events that can’t be read are said to be missing, not shown as none', async ({ page }) => {
  await page.goto('/m/M0021')
  await signIn(page)
  await page.route('**/api/v2/power-events?*since=*', (route) => route.fulfill({ status: 500, json: { error: { code: 'internal', message: 'boom' } } }))
  await page.reload()
  await expect(graph(page).getByText('Couldn’t read what was done to this game, so none of it is marked.')).toBeVisible({ timeout: 15_000 })
})

test('a session that ends says so, not that what was done to the game couldn’t be read', async ({ page, context }) => {
  await page.goto('/m/M0021')
  await signIn(page)
  await expect(liveButton(page)).toBeEnabled()
  await context.clearCookies()
  // Another day's events: a read the server now refuses.
  const refused = page.waitForResponse((r) => r.url().includes('/power-events?') && r.url().includes('since=') && r.status() === 401)
  await graph(page).getByRole('button', { name: 'More controls' }).click()
  const twoDaysAgo = new Date(Date.now() - 2 * 86_400_000).toLocaleDateString('en-CA', { timeZone: 'America/Chicago' })
  await graph(page).getByLabel('Go to a day').fill(twoDaysAgo)
  await refused
  await expect(page.getByText('Your session ended')).toBeVisible()
  await expect(graph(page).getByText(/Couldn’t read what was done/)).toHaveCount(0)
})

test('signed in, a stretch with more events than can be marked says only the newest are', async ({ page }) => {
  await page.goto('/m/M0021')
  await signIn(page)
  await page.route('**/api/v2/power-events?*since=*', (route) => route.fulfill({ json: { events: [], next_before: 1 } }))
  await page.reload()
  await expect(graph(page).getByText('Only the newest 2000 things done to this game are marked.')).toBeVisible({ timeout: 15_000 })
})

test('moved again and again while a slow read is under way, it reads what is in view once that read lands', async ({ page }) => {
  await page.route('**/api/v2/machines/M0021/power?**', async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 3000))
    await route.fallback()
  })
  await page.goto('/m/M0021')
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible({ timeout: 10_000 })
  await graph(page).getByRole('button', { name: 'More controls' }).click()
  const earlier = graph(page).getByRole('button', { name: 'Earlier' })
  // A person's taps: each after the last's read has started (a 90 ms pause), before it lands.
  // Five, so the view is wholly outside what the first tap's read asked for.
  for (let i = 0; i < 5; i++) {
    await earlier.click()
    await page.waitForTimeout(250)
  }
  await expect(graph(page).getByText('no reading')).toHaveCount(0, { timeout: 10_000 })
  await expect(graph(page).getByText(/^\d+(\.\d)? k?W$/)).toBeVisible()
})

test('a read the server never answers fails after 20 s, rather than holding up the graph', async ({ page }) => {
  test.setTimeout(60_000)
  await page.route('**/api/v2/machines/M0021/power?**', () => {}) // never answered
  await page.goto('/m/M0021')
  await expect(graph(page).getByText(/Couldn’t read the graph .*Trying again in \d+ s/)).toBeVisible({ timeout: 30_000 })
})
