import { expect, test, type APIRequestContext, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn, signOut } from './fixtures.ts'

// Duck Locker (M0037) is this file's game: it has no meter, so it reads
// Powered while on and is never Playing (which would ask first), and nothing
// else switches it. One test at a time, as in live.spec.ts.
const DUCK_LOCKER = 'M0037'
test.describe.configure({ mode: 'serial' })

test.afterEach(async ({ request }: { request: APIRequestContext }) => {
  await request.get('/login')
  expect((await request.delete(`/api/v2/machines/${DUCK_LOCKER}/lock`)).status()).toBe(200)
  const response = await request.post(`/api/v2/machines/${DUCK_LOCKER}/power`, { data: { on: true } })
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

test('an operator turns a game off and on, and sees each confirmed', async ({ page }) => {
  await page.goto(`/m/${DUCK_LOCKER}`)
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
  await page.goto(`/m/${DUCK_LOCKER}`)
  await signIn(page)
  await actions(page).getByRole('button', { name: 'Reboot' }).click()
  await expect(actions(page).getByRole('status')).toContainText('Rebooting…')
  await expect(actions(page).getByRole('button', { name: 'Off' })).toBeDisabled()
  await expect(actions(page).getByRole('status')).toHaveText('Rebooted', { timeout: 15_000 })
  await expect(latest(page)).toContainText('You rebooted this')
  await expect(status(page)).toContainText('Powered')
})

test('a visitor sees what a game is doing, and no way to switch it', async ({ page }) => {
  await page.goto(`/m/${DUCK_LOCKER}`)
  await expect(status(page)).toContainText('Powered')
  await expect(page.getByRole('region', { name: 'Actions' })).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Reboot' })).toHaveCount(0)
  // Who did what names people: not for visitors.
  await expect(page.getByRole('region', { name: 'Recently' })).toHaveCount(0)
})

const MESSAGE = 'Flipper coil burnt out; parts on order'

test('an operator locks a game off with a message, and a visitor reads it from the map', async ({ page }) => {
  await page.goto(`/m/${DUCK_LOCKER}`)
  await signIn(page)
  await actions(page).getByRole('button', { name: 'Off' }).click()
  await expect(actions(page).getByRole('status')).toHaveText('Turned off')

  await actions(page).getByRole('button', { name: 'Lock' }).click()
  const ask = page.getByRole('alertdialog', { name: 'Lock Duck Locker (Claw Machine) off?' })
  await ask.getByRole('textbox', { name: /Message/ }).fill(MESSAGE)
  await expectNoAxeViolations(page)
  await ask.getByRole('button', { name: 'Lock off' }).click()

  await expect(status(page)).toContainText('Locked off by you')
  await expect(status(page)).toContainText(`“${MESSAGE}”`)
  // Unlock is all there is to press.
  await expect(actions(page).getByRole('button', { name: 'On' })).toHaveCount(0)
  await expect(actions(page).getByRole('button', { name: 'Unlock' })).toBeEnabled()
  await expect(latest(page)).toContainText(`You locked this off: “${MESSAGE}”`)
  await expectNoAxeViolations(page)

  // Signed out, on the map: the tile says it is locked; its sheet says why, not who.
  await signOut(page)
  await page.goto('/')
  await page
    .getByRole('list', { name: 'Floor map' })
    .getByRole('button', { name: /^Duck Locker \(Claw Machine\) ?, Off, locked off$/ })
    .click()
  const sheet = page.getByRole('dialog', { name: 'Duck Locker (Claw Machine)' })
  await expect(sheet).toContainText('Locked off')
  await expect(sheet).toContainText(`“${MESSAGE}”`)
  await expect(sheet).not.toContainText('Locked off by')
  await expect(sheet.getByRole('button', { name: 'Unlock' })).toHaveCount(0)
})

test('unlocking a game brings its buttons back', async ({ page, request }) => {
  await request.get('/login')
  // The last test's afterEach turned it on; juice locks it only once a reading has said so.
  await expect.poll(async () => (await request.put(`/api/v2/machines/${DUCK_LOCKER}/lock`, { data: { mode: 'on' } })).status()).toBe(200)
  await page.goto(`/m/${DUCK_LOCKER}`)
  await signIn(page)
  await expect(status(page)).toContainText('Locked on')

  await actions(page).getByRole('button', { name: 'Unlock' }).click()
  await expect(actions(page).getByRole('button', { name: 'Off' })).toBeEnabled()
  await expect(status(page)).not.toContainText('Locked')
  await expect(latest(page)).toContainText('You unlocked this')
})
