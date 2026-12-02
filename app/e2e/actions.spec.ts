import { expect, test, type APIRequestContext, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Junk Yard (S0001) is this file's machine: it has no meter, so it reads
// Powered while on and is never Playing (which would ask first), and nothing
// else switches it. One test at a time, as in live.spec.ts.
const JUNK_YARD = 'S0001'
test.describe.configure({ mode: 'serial' })

test.afterEach(async ({ request }: { request: APIRequestContext }) => {
  await request.get('/login')
  const response = await request.post(`/api/v2/machines/${JUNK_YARD}/power`, { data: { on: true } })
  expect([200, 202]).toContain(response.status())
})

function actions(page: Page) {
  return page.getByRole('region', { name: 'Actions' })
}

function status(page: Page) {
  return page.getByRole('region', { name: 'Status' })
}

function latest(page: Page) {
  return page.getByRole('region', { name: 'Recently' }).getByRole('listitem').first()
}

test('an operator turns a machine off and on, and sees each confirmed', async ({ page }) => {
  await page.goto(`/app/m/${JUNK_YARD}`)
  await signIn(page)
  await expect(status(page)).toContainText('Powered')
  // On would change nothing.
  await expect(actions(page).getByRole('button', { name: 'On' })).toBeDisabled()

  await actions(page).getByRole('button', { name: 'Off' }).click()
  await expect(actions(page).getByRole('status')).toHaveText('Turned off')
  await expect(status(page)).toContainText('Off')
  await expect(actions(page).getByRole('button', { name: 'Off' })).toBeDisabled()
  await expect(actions(page).getByRole('button', { name: 'Reboot' })).toBeDisabled()
  // And the audit log has it, without a reload.
  await expect(latest(page)).toContainText('You turned this off')
  await expect(latest(page)).toContainText('just now')
  await expectNoAxeViolations(page)

  await actions(page).getByRole('button', { name: 'On' }).click()
  await expect(actions(page).getByRole('status')).toHaveText('Turned on')
  await expect(status(page)).toContainText('Powered')
})

test('a reboot goes off and comes back on', async ({ page }) => {
  await page.goto(`/app/m/${JUNK_YARD}`)
  await signIn(page)
  await actions(page).getByRole('button', { name: 'Reboot' }).click()
  await expect(actions(page).getByRole('status')).toContainText('Rebooting…')
  await expect(actions(page).getByRole('button', { name: 'Off' })).toBeDisabled()
  await expect(actions(page).getByRole('status')).toHaveText('Rebooted', { timeout: 15_000 })
  await expect(latest(page)).toContainText('You rebooted this')
  await expect(status(page)).toContainText('Powered')
})

test('a visitor sees what a machine is doing, and no way to switch it', async ({ page }) => {
  await page.goto(`/app/m/${JUNK_YARD}`)
  await expect(status(page)).toContainText('Powered')
  await expect(page.getByRole('region', { name: 'Actions' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Reboot' })).toHaveCount(0)
  // Who did what names people: not for visitors.
  await expect(page.getByRole('region', { name: 'Recently' })).toHaveCount(0)
})
