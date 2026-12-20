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
  const yesterday = new Date(Date.now() - 86_400_000).toLocaleDateString('en-CA', { timeZone: 'America/Chicago' })
  await date.fill(yesterday)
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
