import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// The fixture's problems are fixed for the whole run (see games.spec.ts):
// Blackout drawing nothing, Comet abandoned, The Addams Family's strip
// unreachable. Every other game's status moves, so "Powered" with its
// reason is tested in src/screens/Game.test.tsx and shown in /_states.

function statusRegion(page: Page) {
  return page.getByRole('region', { name: 'Status' })
}

test('from the list, a game’s page says what it is doing and for how long', async ({ page }) => {
  await page.goto('/app/games')
  await page.getByRole('link', { name: 'Comet' }).click()
  await expect(page).toHaveURL(/\/app\/m\/M0003$/)

  await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
  await expect(statusRegion(page)).toContainText('Abandoned')
  await expect(statusRegion(page)).toContainText(/Drawing power for (under a minute|\d)/)
  await expect(statusRegion(page)).toContainText(/\d+ W/)
  // Games is where this page lives; the link at the top goes back up to it.
  await expect(navBar(page).getByRole('link', { name: 'Games' })).toHaveAttribute('aria-current', 'page')
  await expectNoAxeViolations(page)

  await page.getByRole('main').getByRole('link', { name: 'Games' }).click()
  await expect(page).toHaveURL(/\/app\/games$/)
})

test('a game drawing nothing, and one juice can’t reach, say so with how long', async ({ page }) => {
  await page.goto('/app/m/M0001')
  await expect(statusRegion(page)).toContainText('No draw')
  await expect(statusRegion(page)).toContainText(/No draw for (under a minute|\d)/)

  await page.goto('/app/m/M0008')
  await expect(page.getByRole('heading', { level: 1, name: 'The Addams Family' })).toBeVisible()
  await expect(statusRegion(page)).toContainText('Unreachable')
  await expect(statusRegion(page)).toContainText(/Not heard from for (under a minute|\d)/)
  await expect(statusRegion(page)).toContainText('Not measured')
  await expectNoAxeViolations(page)
})

test('where a game is plugged in is for signed-in people only', async ({ page }) => {
  await page.goto('/app/m/M0003')
  await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
  await expect(page.getByText(/outlet \d/)).toHaveCount(0)

  await signIn(page)
  const wiring = page.getByRole('link', { name: /^Strip .+ · outlet \d+$/ })
  await expect(wiring).toBeVisible()
  // To the strip it is on, under Outlets.
  await wiring.click()
  await expect(page).toHaveURL(/\/app\/outlets\/E2ESTRIP/)
  await expect(page.getByRole('list', { name: 'Outlets' })).toBeVisible()
  await expectNoAxeViolations(page)
})

test('an unknown asset tag says there is no such game', async ({ page }) => {
  await page.goto('/app/m/NOPE')
  await expect(page.getByRole('heading', { level: 1, name: 'No game NOPE' })).toBeVisible()
  await expect(page.getByRole('main').getByRole('link', { name: 'Games' })).toBeVisible()
  await expectNoAxeViolations(page)
})
