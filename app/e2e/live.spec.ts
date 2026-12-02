import { expect, test, type APIRequestContext } from '@playwright/test'
import { expectNoAxeViolations } from './fixtures.ts'

// Whirlwind (M0021) is this file's machine: nothing else switches it, and the
// interactive fixture (`--interactive`) carries out power commands. One test
// at a time, or one test's clean-up turns it back on under the other.
const WHIRLWIND = 'M0021'
test.describe.configure({ mode: 'serial' })

/** Switch a machine as an operator would, from a session of its own. */
async function power(request: APIRequestContext, on: boolean) {
  await request.get('/login')
  const response = await request.post(`/api/v2/machines/${WHIRLWIND}/power`, { data: { on } })
  expect(response.status()).toBe(202)
}

test.afterEach(async ({ request }) => {
  await power(request, true)
})

test('a machine switched off elsewhere changes on screen without a reload', async ({ page, request }) => {
  await page.goto(`/app/m/${WHIRLWIND}`)
  const status = page.getByRole('region', { name: 'Status' })
  await expect(status).not.toContainText('Off')
  // Live, so no "As of" snapshot time.
  await expect(status).not.toContainText(/As of/)

  await power(request, false)
  await expect(status).toContainText(/Off for/)

  await page.getByRole('main').getByRole('link', { name: 'Machines' }).click()
  const row = page.getByRole('list', { name: 'Machines' }).getByRole('listitem').filter({ hasText: 'Whirlwind' })
  await expect(row).toContainText('Off')
  await power(request, true)
  await expect(row).not.toContainText('Off')
})

test('a dropped connection is shown, and recovers on its own', async ({ page, context, request }) => {
  await page.goto(`/app/m/${WHIRLWIND}`)
  const status = page.getByRole('region', { name: 'Status' })
  await expect(status).not.toContainText(/As of/)

  await context.setOffline(true)
  await expect(page.getByRole('status').filter({ hasText: 'Not live' })).toBeVisible()
  await expectNoAxeViolations(page)

  // What happens while offline is caught up on reconnecting.
  await power(request, false)
  await context.setOffline(false)
  await expect(page.getByRole('status').filter({ hasText: 'Not live' })).toHaveCount(0, { timeout: 15_000 })
  await expect(status).toContainText(/Off for/)
})
