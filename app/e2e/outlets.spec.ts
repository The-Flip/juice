import { expect, test, type Page } from '@playwright/test'
import type { StripList } from '../src/api/schema.ts'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// Outlets: the strips (docs/app-v2/outlet_assignment.md, "Strips"). The fixture has the
// museum's nine, six outlets each, two more with no game (Workshop and Back
// office, which the museum doesn't have), and the museum's three plugs with
// one outlet (tests/e2e/seed.py, STRIPS). `--with-problems` makes History of
// Pinball unreachable, Blackout and Lightning No draw, and Comet Abandoned.
// The first seven strips have a name in the Kasa app ("Power Strip_E2E1"…),
// as tap would report it.

const strip = (n: number) => `/outlets/E2ESTRIP${String(n).padStart(2, '0')}${'0'.repeat(24)}`
const deviceOf = (path: string) => path.split('/').pop()
// Comet's, on outlet 3.
const FRONT_HALF = strip(6)
// Outlet 5 is a spare with something plugged into it, drawing.
const TILE_WALL = strip(4)
// Nothing else reads this strip's name: this file renames it, and puts it back.
const FIREBALL_AZTEC = strip(3)

function strips(page: Page) {
  return page.getByRole('list', { name: 'Strips', exact: true })
}

function outlets(page: Page) {
  return page.getByRole('list', { name: 'Outlets' })
}

test('a visitor has no Outlets button, and is asked to sign in', async ({ page }) => {
  await page.goto('/')
  await expect(navBar(page).getByRole('link', { name: 'Home' })).toBeVisible()
  await expect(navBar(page).getByRole('link', { name: 'Outlets' })).toHaveCount(0)
  await page.goto('/outlets')
  await expect(page.getByRole('heading', { level: 1, name: 'Outlets' })).toBeVisible()
  await expect(page.getByText('Sign in to see the outlets.')).toBeVisible()
})

test('signed in, Outlets lists every strip from the top of the map down', async ({ page }) => {
  await page.goto('/')
  await signIn(page)
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await expect(page.getByRole('heading', { level: 1, name: 'Outlets' })).toBeVisible()
  await expect(navBar(page).getByRole('link', { name: 'Outlets' })).toHaveAttribute('aria-current', 'page')

  const rows = strips(page).getByRole('listitem')
  await expect(rows).toHaveCount(11)
  // By where each strip's first game stands, row by row: Pokémon in the
  // room's first row, Medieval Madness in its last. Then the strips with no
  // game on the map, by name. Not the server's order, which the fixture's
  // dashboard order makes Workshop, Back office, then these nine backwards.
  await expect(rows).toHaveText([
    /^Coin-Op\/Neon/,
    /^Art row/,
    /^History of Pinball/,
    /^Fireball\/Aztec row/,
    /^tile wall row/,
    /^Godzilla Row \(Right\)/,
    /^double row, front half/,
    /^double row, back half/,
    /^Godzilla Row \(Left\)/,
    /^Back office/,
    /^Workshop/,
  ])
  await expect(rows.nth(9)).toContainText('No game on the map')
  await expect(rows.nth(10)).toContainText('No game on the map')
  await expect(strips(page).getByRole('listitem').filter({ hasText: 'double row, back half' })).toContainText('6 games · full')
  await expect(strips(page).getByRole('listitem').filter({ hasText: 'History of Pinball' })).toContainText('Can’t reach')
  await expect(page.getByRole('list', { name: 'Plugs of their own' }).getByRole('listitem')).toHaveCount(3)
  await expectNoAxeViolations(page)
})

test('tapping a game on the map opens its strip', async ({ page }) => {
  await page.goto('/outlets')
  await signIn(page)
  const map = page.getByRole('list', { name: 'Floor map' })
  await map.getByRole('link', { name: /^Comet, / }).click()
  await expect(page).toHaveURL(FRONT_HALF)
  await expect(page.getByRole('heading', { level: 1, name: 'double row, front half' })).toBeVisible()
})

test('a strip tapped to, from far down the list, opens at its top, and the bottom bar goes to the top of its page', async ({ page }) => {
  await page.goto('/outlets')
  await signIn(page)
  const last = strips(page).getByRole('link', { name: /^Godzilla Row \(Left\)/ })
  await last.scrollIntoViewIfNeeded()
  expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(0)
  await last.click()
  await expect(page.getByRole('heading', { level: 1, name: 'Godzilla Row (Left)' })).toBeVisible()
  expect(await page.evaluate(() => window.scrollY)).toBe(0)

  // Down the list again, and Outlets in the bottom bar goes back to the top of it.
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await last.scrollIntoViewIfNeeded()
  expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(0)
  await navBar(page).getByRole('link', { name: 'Outlets' }).click()
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(0)
})

test('a strip shows its outlets, and an outlet its game', async ({ page }) => {
  await page.goto(FRONT_HALF)
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: 'double row, front half' })).toBeVisible()
  await expect(page.getByText('Power Strip_E2E7')).toBeVisible()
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
  await page.goto(TILE_WALL)
  await signIn(page)
  await outlets(page).getByRole('button', { name: /^Outlet 5: Open/ }).click()
  const sheet = page.getByRole('dialog')
  await expect(sheet.getByRole('heading', { name: 'Outlet 5' })).toBeVisible()
  await expect(sheet).toContainText('No game on this outlet')
  await expect(sheet).toContainText('Unused')
})

test('an operator switches an outlet with no game off and on, and sees each confirmed', async ({ page }) => {
  // Room for the cleanup after a failure: an Off the outlet never confirms
  // holds it for the server's 23.5 s, and the failure should be what is reported.
  test.setTimeout(60_000)
  await page.goto(TILE_WALL)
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

/** The tile wall row's outlet 5, which has no game, as juice last read it. */
async function outletFive(page: Page): Promise<{ plug_id: number; relay: 'on' | 'off' | null }> {
  const read = await page.request.get('/api/v2/strips')
  expect(read.ok()).toBe(true)
  const { strips } = (await read.json()) as StripList
  const outlet = strips.find((each) => each.device_id === deviceOf(TILE_WALL))?.outlets.find((each) => each.outlet === 5)
  if (outlet === undefined) throw new Error('the fixture has no outlet 5 on the tile wall row')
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
  const warn = (why: unknown) => console.warn("could not turn the tile wall row's outlet 5 back on:", why)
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
  await page.goto(FIREBALL_AZTEC)
  await signIn(page)
  await expect(page.getByRole('heading', { level: 1, name: 'Fireball/Aztec row' })).toBeVisible()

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

    await page.goto(FIREBALL_AZTEC)
    await rename('Fireball/Aztec row')
    await expect(page.getByRole('heading', { level: 1, name: 'Fireball/Aztec row' })).toBeVisible()
  } finally {
    // Back as it was even when the test fails, or a retry would start from
    // "Back wall". Not an expect: that would hide why the test failed.
    const restored = await page.request.put(`/api/v2/strips/${deviceOf(FIREBALL_AZTEC)}/name`, { data: { name: 'Fireball/Aztec row' } })
    if (!restored.ok()) console.warn(`could not put the strip's name back: HTTP ${restored.status()}`)
  }
})

test('loose ends sum up where the map and the outlets disagree, and open to what fixes each', async ({ page }) => {
  await page.goto('/outlets')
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
