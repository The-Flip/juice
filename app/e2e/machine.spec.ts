import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// The fixture's problems are fixed for the whole run (see machines.spec.ts):
// Blackout drawing nothing, Comet abandoned, The Addams Family's strip
// unreachable. Every other machine's status moves, so "Powered" with its
// reason is tested in src/screens/Machine.test.tsx and shown in /_states.

function statusRegion(page: Page) {
  return page.getByRole('region', { name: 'Status' })
}

test('from the list, a machine’s page says what it is doing and for how long', async ({ page }) => {
  await page.goto('/app/machines')
  await page.getByRole('link', { name: 'Comet' }).click()
  await expect(page).toHaveURL(/\/app\/m\/M0003$/)

  await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
  await expect(statusRegion(page)).toContainText('Abandoned')
  await expect(statusRegion(page)).toContainText(/Drawing power for (under a minute|\d)/)
  await expect(statusRegion(page)).toContainText(/\d+ W/)
  // Machines is where this page lives; the link at the top goes back up to it.
  await expect(navBar(page).getByRole('link', { name: 'Machines' })).toHaveAttribute('aria-current', 'page')
  await expectNoAxeViolations(page)

  await page.getByRole('main').getByRole('link', { name: 'Machines' }).click()
  await expect(page).toHaveURL(/\/app\/machines$/)
})

test('a machine drawing nothing, and one juice can’t reach, say so with how long', async ({ page }) => {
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

test('where a machine is plugged in is for signed-in people only', async ({ page }) => {
  await page.goto('/app/m/M0003')
  await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
  await expect(page.getByText(/outlet \d/)).toHaveCount(0)

  await signIn(page)
  await expect(page.getByText(/^Strip .+ · outlet \d+$/)).toBeVisible()
  await expectNoAxeViolations(page)
})

test('an unknown asset tag says there is no such machine', async ({ page }) => {
  await page.goto('/app/m/NOPE')
  await expect(page.getByRole('heading', { level: 1, name: 'No machine NOPE' })).toBeVisible()
  await expect(page.getByRole('main').getByRole('link', { name: 'Machines' })).toBeVisible()
  await expectNoAxeViolations(page)
})
