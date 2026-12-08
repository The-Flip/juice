import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Calibration (docs/app-v2/calibration.md): the floor's games, with the minutes
// of labelled power data juice holds for each, by label. The fixture holds
// some for two games, Monopoly and Godzilla (tests/e2e/seed.py, CALIBRATED),
// which no test here labels, and none for any other. Duck Locker is on a plug
// of its own with no energy meter, so there is nothing of it to label.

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
  // The seed's labelled games (tests/e2e/seed.py, CALIBRATED): Godzilla, still
  // missing Abandoned, among the first; Monopoly, with all three, after them,
  // by name with Duck Locker, which has no meter and so no 0.
  await expect(table(page).getByRole('row', { name: /^Godzilla/ }).getByRole('cell')).toHaveText(['Godzilla (Premium)', '12', '6', '0'])
  await expect(table(page).getByRole('row', { name: /^Monopoly/ }).getByRole('cell')).toHaveText(['Monopoly', '10', '15', '8'])
  const rows = table(page).getByRole('row')
  await expect(rows.nth(-2)).toHaveAccessibleName(/^Duck Locker/)
  await expect(rows.nth(-1)).toHaveAccessibleName(/^Monopoly/)
  const names = await rows.allTextContents()
  expect(names.findIndex((name) => name.startsWith('Godzilla'))).toBeLessThan(names.findIndex((name) => name.startsWith('Duck Locker')))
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

// A game's calibration screen. Each test labels a game of its own; Blackout is
// No draw under `--with-problems`.

function startButtons(page: Page) {
  return page.getByRole('group', { name: 'Start collecting data for:' }).getByRole('button')
}

function minutesHeld(page: Page) {
  return page.getByRole('list', { name: 'Minutes held' }).getByRole('listitem')
}

function recent(page: Page) {
  return page.getByRole('list', { name: 'Recent sessions' }).getByRole('listitem')
}

/**
 * Runs `labelling`, then discards whatever session is left on the game, so a
 * failure partway doesn't leave one running for a retry to trip over (the
 * fixture server outlives a test). With none left, juice answers 409: fine.
 */
async function discardingAfter(page: Page, assetId: string, labelling: () => Promise<void>) {
  try {
    await labelling()
  } finally {
    await page.request.delete(`/api/v2/machines/${assetId}/calibration/session`)
  }
}

test('a visitor is asked to sign in on a game’s calibration screen', async ({ page }) => {
  await page.goto('/calibration/M0042')
  await expect(page.getByText('Sign in to see calibration.')).toBeVisible()
  await expect(startButtons(page)).toHaveCount(0)
})

test('from the list, label a game: start, switch, stop', async ({ page }) => {
  await page.goto('/calibration')
  await signIn(page)
  // A tap anywhere on the row, not only on the name: here, at its right end, on its Abandoned minutes.
  const kicker = table(page).getByRole('row', { name: /^Kicker/ })
  const box = await kicker.boundingBox()
  if (!box) throw new Error('no Kicker row on screen')
  await kicker.click({ position: { x: box.width - 12, y: box.height / 2 } })
  await expect(page).toHaveURL('/calibration/M0042')
  await expect(page.getByRole('heading', { level: 1, name: 'Kicker' })).toBeVisible()
  await expect(startButtons(page)).toHaveText(['Attract', 'Playing', 'Abandoned'])

  await discardingAfter(page, 'M0042', async () => {
    await startButtons(page).filter({ hasText: 'Playing' }).click()
    const running = page.getByRole('region', { name: 'Labelling' })
    await expect(running).toContainText(/Playing\s*0:0\d/)
    await expect(running.getByRole('button')).toHaveText(['Stop', 'Discard', 'Switch to Attract', 'Switch to Abandoned'])
    await expect(running).toContainText(/Playing\s*0:0[2-9]/)

    await running.getByRole('button', { name: 'Switch to Attract' }).click()
    // Long enough to count: a session stopped within half a second holds 0 s.
    await expect(running).toContainText(/Attract\s*0:0[2-9]/)
    await running.getByRole('button', { name: 'Stop' }).click()
    // Inside, so the cleanup's discard can't reach juice before the stop does.
    await expect(startButtons(page)).toHaveText(['Attract', 'Playing', 'Abandoned'])
  })

  await expect(recent(page).nth(0)).toContainText(/Attract.*Kept/)
  await expect(recent(page).nth(1)).toContainText(/Playing.*Kept/)
  // Kept: counted, by the clock until juice copies the readings. Not "0" (a
  // retry finds the minutes an earlier attempt kept, so not "<1" either).
  await expect(minutesHeld(page)).toHaveText([/^Attract(<1|\d+) min$/, /^Playing(<1|\d+) min$/, /^Abandoned/])
  await expect(minutesHeld(page).first()).not.toHaveText('Attract0 min')
  await expect(minutesHeld(page).nth(1)).not.toHaveText('Playing0 min')
  await expectNoAxeViolations(page)
})

test('discard throws the session away', async ({ page }) => {
  await page.goto('/calibration/M0008')
  await signIn(page)
  await expect(minutesHeld(page)).toHaveCount(3)
  const before = await minutesHeld(page).allTextContents()
  await discardingAfter(page, 'M0008', async () => {
    await startButtons(page).filter({ hasText: 'Abandoned' }).click()
    const running = page.getByRole('region', { name: 'Labelling' })
    await running.getByRole('button', { name: 'Discard' }).click()
    await expect(startButtons(page)).toHaveCount(3)
  })
  await expect(recent(page).nth(0)).toContainText(/Abandoned.*Discarded/)
  await expect(minutesHeld(page)).toHaveText(before)
})

test('a session keeps running across a reload, its clock from when it started', async ({ page }) => {
  await page.goto('/calibration/M0040')
  await signIn(page)
  await discardingAfter(page, 'M0040', async () => {
    await startButtons(page).filter({ hasText: 'Attract' }).click()
    const running = page.getByRole('region', { name: 'Labelling' })
    await expect(running).toContainText(/Attract\s*0:0[5-9]/, { timeout: 10_000 })
    await page.reload()
    // Within 3 s of the reload: a clock that started again at load would need 5.
    await expect(running).toContainText(/Attract\s*0:(0[5-9]|1\d)/, { timeout: 3_000 })
  })
})

test('a game drawing no power says the session isn’t counting', async ({ page }) => {
  await page.goto('/calibration/M0013')
  await signIn(page)
  await discardingAfter(page, 'M0013', async () => {
    await startButtons(page).filter({ hasText: 'Attract' }).click()
    await expect(page.getByText('Not counting: it isn’t drawing power.')).toBeVisible()
  })
})

test('a game with no meter has nothing to label', async ({ page }) => {
  await page.goto('/calibration/M0037')
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: /^Duck Locker/ })).toBeVisible()
  await expect(page.getByText('It has no meter, so there is nothing to label.')).toBeVisible()
  await expect(startButtons(page)).toHaveCount(0)
})

test('a game not on the floor says so', async ({ page }) => {
  await page.goto('/calibration/NOPE')
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: 'No game NOPE on the floor' })).toBeVisible()
})
