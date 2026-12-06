import { expect, test, type Page } from '@playwright/test'
import type { StripList } from '../src/api/schema.ts'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// Outlets: the strips (docs/app-v2/outlet_assignment.md, "Strips"). The fixture has eight,
// "Row 1" to "Row 8", six outlets each, its games filling them in order from
// Row 1 (Blackout, Cyclone and Comet first) so that Rows 6 to 8 have none,
// and three plugs with one outlet. `--with-problems` makes Row 2 unreachable,
// Blackout and Cyclone No draw, and Comet Abandoned. Rows 1 to 6 have a name
// in the Kasa app ("Power Strip_E2E1"…), as tap would report it.

const ROW_1 = `/app/outlets/E2ESTRIP00${'0'.repeat(24)}`
const ROW_5 = `/app/outlets/E2ESTRIP04${'0'.repeat(24)}`
// Nothing else reads Row 8's name: this file renames it, and puts it back.
const deviceOf = (path: string) => path.split('/').pop()
const ROW_8 = `/app/outlets/E2ESTRIP07${'0'.repeat(24)}`

function strips(page: Page) {
  return page.getByRole('list', { name: 'Strips', exact: true })
}

function outlets(page: Page) {
  return page.getByRole('list', { name: 'Outlets' })
}

test('a visitor has no Outlets button, and is asked to sign in', async ({ page }) => {
  await page.goto('/app/')
  await expect(navBar(page).getByRole('link', { name: 'Home' })).toBeVisible()
  await expect(navBar(page).getByRole('link', { name: 'Outlets' })).toHaveCount(0)
  await page.goto('/app/outlets')
  await expect(page.getByRole('heading', { level: 1, name: 'Outlets' })).toBeVisible()
  await expect(page.getByText('Sign in to see the outlets.')).toBeVisible()
})

test('signed in, Outlets lists every strip from the top of the map down', async ({ page }) => {
  await page.goto('/app/')
  await signIn(page)
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await expect(page.getByRole('heading', { level: 1, name: 'Outlets' })).toBeVisible()
  await expect(navBar(page).getByRole('link', { name: 'Outlets' })).toHaveAttribute('aria-current', 'page')

  const rows = strips(page).getByRole('listitem')
  await expect(rows).toHaveCount(8)
  // Blackout stands top left of the room, and is on Row 1.
  await expect(rows.first()).toContainText('Row 1')
  await expect(rows.first()).toContainText('6 games · full')
  await expect(strips(page).getByRole('listitem').filter({ hasText: 'Row 2' })).toContainText('Can’t reach')
  // No game of theirs on the map: last, by name.
  await expect(rows.nth(5)).toContainText('Row 6')
  await expect(rows.nth(6)).toContainText('Row 7')
  await expect(rows.nth(7)).toContainText('Row 8')
  await expect(rows.nth(7)).toContainText('No game on the map')
  await expect(page.getByRole('list', { name: 'Plugs of their own' }).getByRole('listitem')).toHaveCount(3)
  await expectNoAxeViolations(page)
})

test('tapping a game on the map opens its strip', async ({ page }) => {
  await page.goto('/app/outlets')
  await signIn(page)
  const map = page.getByRole('list', { name: 'Floor map' })
  await map.getByRole('link', { name: /^Comet, / }).click()
  await expect(page).toHaveURL(ROW_1)
  await expect(page.getByRole('heading', { level: 1, name: 'Row 1' })).toBeVisible()
})

test('a strip tapped to, from far down the list, opens at its top, and the bottom bar goes to the top of its page', async ({ page }) => {
  await page.goto('/app/outlets')
  await signIn(page)
  const row5 = strips(page).getByRole('link', { name: /^Row 5/ })
  await row5.scrollIntoViewIfNeeded()
  expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(0)
  await row5.click()
  await expect(page.getByRole('heading', { level: 1, name: 'Row 5' })).toBeVisible()
  expect(await page.evaluate(() => window.scrollY)).toBe(0)

  // Down the list again, and Outlets in the bottom bar goes back to the top of it.
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await row5.scrollIntoViewIfNeeded()
  expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(0)
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(0)
})

test('a strip shows its outlets, and an outlet its game', async ({ page }) => {
  await page.goto(ROW_1)
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: 'Row 1' })).toBeVisible()
  await expect(page.getByText('Power Strip_E2E1')).toBeVisible()
  await expect(outlets(page).getByRole('listitem')).toHaveCount(6)
  const comet = outlets(page).getByRole('button', { name: /^Outlet 3: Comet/ })
  await expect(comet).toContainText('Abandoned')
  // Where it stands: its games numbered by outlet on the floor map.
  await expect(page.getByRole('list', { name: 'Floor map' })).toBeVisible()
  await expectNoAxeViolations(page)

  await comet.click()
  const sheet = page.getByRole('dialog')
  await expect(sheet.getByRole('link', { name: 'Comet' })).toBeVisible()
  await expect(sheet.getByRole('button', { name: 'Reboot' })).toBeVisible()
  await expectNoAxeViolations(page)
  await page.keyboard.press('Escape')
  await expect(sheet).toHaveCount(0)
})

test('an outlet with no game says so, and what its label is', async ({ page }) => {
  await page.goto(ROW_5)
  await signIn(page)
  await outlets(page).getByRole('button', { name: /^Outlet 5: Open/ }).click()
  const sheet = page.getByRole('dialog')
  await expect(sheet.getByRole('heading', { name: 'Outlet 5' })).toBeVisible()
  await expect(sheet).toContainText('No game on this outlet')
  await expect(sheet).toContainText('Outlet 5-5')
})

test('an operator switches an outlet with no game off and on, and sees each confirmed', async ({ page }) => {
  // Room for the cleanup after a failure: an Off the outlet never confirms
  // holds it for the server's 23.5 s, and the failure should be what is reported.
  test.setTimeout(60_000)
  await page.goto(ROW_5)
  await signIn(page)
  // Found first, so the cleanup has it whatever happens after.
  const plug = (await outletFive(page)).plug_id
  const row = outlets(page).getByRole('button', { name: /^Outlet 5: Open/ })
  // Set once the test has turned it back on itself: only a failure needs the cleanup.
  let restored = false
  try {
    await expect(row).toContainText('powered')
    await row.click()
    const sheet = page.getByRole('dialog')
    const actions = sheet.getByRole('region', { name: 'Actions' })
    // On would change nothing.
    await expect(actions.getByRole('button', { name: 'On' })).toBeDisabled()
    // No game: nothing to reboot or lock.
    await expect(actions.getByRole('button', { name: 'Reboot' })).toHaveCount(0)
    await expect(actions.getByRole('button', { name: 'Lock' })).toHaveCount(0)

    await actions.getByRole('button', { name: 'Off' }).click()
    await expect(actions.getByRole('status')).toHaveText('Turned off')
    // Its status is read again when the command ends: there are no ticks without a game.
    await expect(sheet.getByRole('paragraph').filter({ hasText: /^Off$/ })).toBeVisible()
    await expect(sheet).toContainText('0 W')
    await expect(actions.getByRole('button', { name: 'Off' })).toBeDisabled()
    await expectNoAxeViolations(page)
    // And the strip's list, behind the sheet.
    await page.keyboard.press('Escape')
    await expect(row).toContainText('off')

    await row.click()
    await actions.getByRole('button', { name: 'On' }).click()
    await expect(actions.getByRole('status')).toHaveText('Turned on')
    await page.keyboard.press('Escape')
    await expect(row).toContainText('powered')
    restored = true
  } finally {
    // On again when the test failed, as the fixture had it. Never thrown:
    // that would hide why the test failed.
    if (!restored) await turnBackOn(page, plug)
  }
})

/** Row 5's outlet 5, which has no game, as juice last read it. */
async function outletFive(page: Page): Promise<{ plug_id: number; relay: 'on' | 'off' | null }> {
  const read = await page.request.get('/api/v2/strips')
  expect(read.ok()).toBe(true)
  const { strips } = (await read.json()) as StripList
  const outlet = strips.find((each) => each.device_id === deviceOf(ROW_5))?.outlets.find((each) => each.outlet === 5)
  if (outlet === undefined) throw new Error('the fixture has no outlet 5 on Row 5')
  return outlet
}

/**
 * Sends On until juice takes it, through an Off still being sent (which
 * refuses it), then waits for the relay to read on: a 202 is not done. Not
 * judged from the relay first, which reads on while an Off is still on its
 * way. Warns rather than throws.
 */
async function turnBackOn(page: Page, plug: number) {
  const until = Date.now() + 25_000
  const warn = (why: unknown) => console.warn("could not turn Row 5's outlet 5 back on:", why)
  try {
    let sent = false
    while (!sent && Date.now() < until) {
      const answer = await page.request.post(`/api/v2/outlets/${plug}/power`, { data: { on: true } })
      if (answer.ok()) sent = true
      else {
        // Only an Off still under way passes; anything else won't by waiting.
        const code = answer.status() === 409 ? ((await answer.json()) as { error?: { code?: string } }).error?.code : null
        if (code !== 'command_in_flight') return warn(`HTTP ${answer.status()} ${code ?? ''}`)
        await page.waitForTimeout(1_000)
      }
    }
    while (sent && Date.now() < until) {
      if ((await outletFive(page)).relay === 'on') return
      await page.waitForTimeout(500)
    }
    warn('not on after 25 s')
  } catch (error) {
    warn(error)
  }
}

test('a strip can be renamed, and back', async ({ page }) => {
  await page.goto(ROW_8)
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: 'Row 8' })).toBeVisible()

  const rename = async (name: string) => {
    await page.getByRole('button', { name: 'Rename' }).click()
    const sheet = page.getByRole('dialog')
    await sheet.getByRole('textbox', { name: 'Name' }).fill(name)
    await sheet.getByRole('button', { name: 'Save' }).click()
    await expect(sheet).toHaveCount(0)
  }
  try {
    await rename('Back wall')
    await expect(page.getByRole('heading', { level: 1, name: 'Back wall' })).toBeVisible()
    await page.getByRole('link', { name: 'Outlets' }).first().click()
    await expect(strips(page)).toContainText('Back wall')

    await page.goto(ROW_8)
    await rename('Row 8')
    await expect(page.getByRole('heading', { level: 1, name: 'Row 8' })).toBeVisible()
  } finally {
    // Back as it was even when the test fails, or a retry would start from
    // "Back wall". Not an expect: that would hide why the test failed.
    const restored = await page.request.put(`/api/v2/strips/${deviceOf(ROW_8)}/name`, { data: { name: 'Row 8' } })
    if (!restored.ok()) console.warn(`could not put Row 8's name back: HTTP ${restored.status()}`)
  }
})

test('loose ends sum up where the map and the outlets disagree, and open to what fixes each', async ({ page }) => {
  await page.goto('/app/outlets')
  await signIn(page)
  const ends = page.getByRole('region', { name: 'Loose ends' })
  // The fixture's games with no outlet in juice stand on the map.
  const summary = ends.getByText(/^\d+ games on no outlet/)
  await expect(summary).toBeVisible()
  await expect(ends.getByRole('link', { name: 'Plug in The Sports Zone' })).toBeHidden()
  await summary.click()
  await expectNoAxeViolations(page)
  await ends.getByRole('link', { name: 'Plug in The Sports Zone' }).click()
  await expect(page.getByRole('heading', { name: 'Plug in The Sports Zone' })).toBeVisible()
  await page.getByRole('button', { name: 'Back' }).click()
  await expect(page.getByRole('heading', { name: 'Outlets' })).toBeVisible()
})
