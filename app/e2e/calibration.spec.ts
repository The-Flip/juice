import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Calibration (docs/app-v2/calibration.md): the floor's games, with the minutes
// of labelled power data juice holds for each, by label. The fixture holds
// none. Duck Locker is on a plug of its own with no energy meter
// (tests/e2e/seed.py), so there is nothing of it to label.

// A game has one session, so the tests here run one at a time: run at once,
// one test's session shows on the row another reads, and one copy's cancel
// ends another's session (--repeat-each, or a retry).
test.describe.configure({ mode: 'serial' })

const ADD_A_BALL = '/api/v2/machines/M0041/calibration/session'
const STOCK_CAR = '/api/v2/machines/M0043/calibration/session'

function table(page: Page) {
  return page.getByRole('table', { name: 'Calibration data' })
}

test('a visitor is asked to sign in', async ({ page }) => {
  await page.goto('/calibration')
  await expect(page.getByRole('heading', { level: 1, name: 'Calibration' })).toBeVisible()
  await expect(page.getByText('Sign in to see calibration.')).toBeVisible()
  await expect(table(page)).toHaveCount(0)
})

test('signed in, the gear menu opens Calibration: the floor’s games, minutes by label', async ({ page }) => {
  await page.goto('/')
  await signIn(page)
  await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).click()
  await page.getByRole('menuitem', { name: 'Calibration' }).click()

  await expect(page).toHaveURL('/calibration')
  await expect(page.getByRole('heading', { level: 1, name: 'Calibration' })).toBeVisible()
  await expect(table(page).getByRole('columnheader')).toHaveText(['Game', 'Attract', 'Playing', 'Abandoned'])
  const addABall = table(page).getByRole('row', { name: /^Add-A-Ball/ })
  await expect(addABall.getByRole('cell')).toHaveText(['Add-A-Ball', '0', '0', '0'])
  await expect(table(page).getByRole('row', { name: /^Duck Locker/ }).getByRole('cell')).toHaveText([/^Duck Locker.*No meter$/, '–', '–', '–'])
  await expectNoAxeViolations(page)
})

test('a game being labelled says which label, and for how long', async ({ page }) => {
  await page.goto('/')
  await signIn(page)
  const started = await page.request.put(ADD_A_BALL, { data: { label: 'playing' } })
  expect(started.status()).toBe(200)
  try {
    await page.goto('/calibration')
    const addABall = table(page).getByRole('row', { name: /^Add-A-Ball/ })
    await expect(addABall).toContainText(/Playing for 0:0\d/)
  } finally {
    await page.request.delete(ADD_A_BALL)
  }
})

test('the list follows a session started on another device', async ({ page }) => {
  await page.goto('/calibration')
  await signIn(page)
  const stockCar = table(page).getByRole('row', { name: /^Stock Car/ })
  await expect(stockCar.getByRole('cell')).toHaveText(['Stock Car', '0', '0', '0'])
  // The same session as the page's, but not the page: the stream is what tells it.
  const started = await page.request.put(STOCK_CAR, { data: { label: 'abandoned' } })
  expect(started.status()).toBe(200)
  try {
    await expect(stockCar).toContainText(/Abandoned for 0:0\d/)
  } finally {
    await page.request.delete(STOCK_CAR)
  }
  await expect(stockCar).not.toContainText('Abandoned for')
})
