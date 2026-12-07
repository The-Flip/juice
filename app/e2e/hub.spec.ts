import { expect, test, type APIRequestContext, type Locator, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// The hub's floor map (docs/app-v2/floor_map.md). The fixture is the
// museum's room as production has it (tests/e2e/seed.py): 34 games on
// outlets and six juice has no outlet for, 40 tiles. `--with-problems` makes
// Blackout and Lightning No draw, Comet Abandoned and the History of Pinball
// strip, The Getaway's, Unreachable for the whole run.

// Medieval Madness (M0027) is this file's game: nothing else switches it, and
// it isn't on the strip `--with-problems` makes unreachable.
const MEDIEVAL_MADNESS = 'M0027'

function floorMap(page: Page) {
  return page.getByRole('list', { name: 'Floor map' })
}

function tile(page: Page, name: string) {
  return floorMap(page).getByRole('listitem').filter({ hasText: name })
}

/**
 * Whether the tile of the game a screen reader calls `spoken` shows `name`:
 * its name as the tile writes it (shorter, or whole), and no more. A whole
 * name's text also holds what a screen reader hears after it (", Playing").
 */
async function expectShown(page: Page, spoken: string, name: string) {
  const escape = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  const text = floorMap(page)
    // Chrome hears "Blackout , No draw": the status is a block of its own to it.
    .getByRole('button', { name: new RegExp(`^${escape(spoken)} ?, `) })
    .locator('span')
    .first()
  await expect(text).toHaveText(new RegExp(`^${escape(name)}(, .*)?$`))
}

async function power(request: APIRequestContext, on: boolean) {
  await request.get('/login')
  const response = await request.post(`/api/v2/machines/${MEDIEVAL_MADNESS}/power`, { data: { on } })
  expect(response.status()).toBe(202)
}

async function expectTheMap(page: Page) {
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  // Read in the room's order: by row, then column. Duck Locker stands top left.
  await expect(floorMap(page).getByRole('listitem').first()).toContainText('Duck Locker')
  await expect(tile(page, 'Blackout')).toContainText('No draw')
  await expect(tile(page, 'Comet')).toContainText('Abandoned')
  await expect(tile(page, 'Getaway')).toContainText('Unreachable')
  // A tile drops a leading "The" and what's in brackets; a screen reader
  // hears the game's whole name, as its sheet and page say it.
  await expectShown(page, 'The Addams Family (Coin Op)', 'Addams Family')
  await expectShown(page, 'Centipede (Arcade Game)', 'Centipede')
  await expectShown(page, 'Aztec (EM)', 'Aztec')
  // A game juice has no outlet for: on the map, with no status.
  await expectShown(page, 'The Sports Zone', 'Sports Zone')
  // FlipFix's short name, when it has one.
  await expectShown(page, 'Sankyo Type II Pachinko', 'Type II Pachinko')
  // Two that would both read "Fireball" keep what tells them apart.
  await expectShown(page, 'Fireball (Home Edition)', 'Fireball (Home)')
  // Every game is a button that opens its sheet.
  await expect(floorMap(page).getByRole('button')).toHaveCount(40)
}

test('a visitor sees every game in its place on the hub', async ({ page }) => {
  await page.goto('/')
  await expectTheMap(page)
  await expectNoAxeViolations(page)
})

test('signed in, the map is the same', async ({ page }) => {
  await page.goto('/')
  await signIn(page)
  await expectTheMap(page)
  await expectNoAxeViolations(page)
})

test('on a phone the map uses the full width', async ({ page }) => {
  await page.goto('/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  const map = await floorMap(page).boundingBox()
  const width = page.viewportSize()?.width
  expect(map?.x).toBe(0)
  expect(map?.width).toBe(width)
})

// The map on its own fits between the header and the bar. With Needs
// attention above it (the fixture always has problems) the page scrolls to it.
async function expectItFitsAboveTheBar(page: Page) {
  await page.goto('/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  const map = await floorMap(page).boundingBox()
  const header = await page.getByRole('banner').boundingBox()
  const bar = await page.getByRole('navigation', { name: 'Main' }).boundingBox()
  if (!map || !header || !bar) throw new Error('the map, header or bar is not on screen')
  expect(map.height).toBeLessThanOrEqual(bar.y - (header.y + header.height))
}

test('on a phone the map on its own fits above the navigation bar', async ({ page }) => {
  await expectItFitsAboveTheBar(page)
})

// Every tile's text, in px.
async function tileTextSizes(page: Page): Promise<number[]> {
  return floorMap(page)
    .getByRole('button')
    .evaluateAll((buttons) => buttons.map((button) => parseFloat(getComputedStyle(button.firstElementChild ?? button).fontSize)))
}

test('on a phone a name too long for its tile is shown whole in smaller text, not cut', async ({ page }) => {
  await page.goto('/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  // Each was cut in the middle at the map's own size on a 390 px phone: a
  // word wider than the tile ("Centipede", "Bagatelle"), or three words
  // that need three lines.
  for (const [spoken, name] of [
    ['Centipede (Arcade Game)', 'Centipede'],
    ['Classic Pin Bagatelle', 'Classic Pin Bagatelle'],
    ['Revenge From Mars', 'Revenge From Mars'],
  ]) {
    await expectShown(page, spoken, name)
  }
  const sizes = await tileTextSizes(page)
  // Only the names that need it are smaller: the rest keep the map's size.
  expect(Math.min(...sizes)).toBeGreaterThanOrEqual(10)
  expect(Math.min(...sizes)).toBeLessThan(Math.max(...sizes))
})

// Whatever a tile shows fits inside it: the browser clips nothing the map
// measured as fitting. On phones from the smallest to the largest.
for (const viewport of [
  { width: 360, height: 780 },
  { width: 375, height: 667 },
  { width: 390, height: 844 },
  { width: 430, height: 932 },
]) {
  test.describe(`on a ${viewport.width} × ${viewport.height} phone`, () => {
    test.use({ viewport })
    test('every name fits its tile', async ({ page }) => {
      await page.goto('/')
      await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
      // Once the web font is in: the map measures again then, and so must this.
      await page.evaluate(() => document.fonts.ready)
      const overflowing = await floorMap(page)
        .getByRole('button')
        .evaluateAll((buttons) =>
          buttons
            .map((button) => button.firstElementChild)
            .filter((text) => text !== null)
            // Within a pixel: scrollHeight rounds up where clientHeight rounds down.
            .filter((text) => text.scrollWidth > text.clientWidth + 1 || text.scrollHeight > text.clientHeight + 1)
            .map((text) => text.textContent),
        )
      expect(overflowing).toEqual([])
    })
  })
}

test.describe('on the smallest phone', () => {
  test.use({ viewport: { width: 375, height: 667 } })
  test('the map still fits above the navigation bar', async ({ page }) => {
    await expectItFitsAboveTheBar(page)
  })
})

test.describe('on the front-desk tablet', () => {
  test.use({ viewport: { width: 1024, height: 768 } })
  test('the map fits above the navigation bar', async ({ page }) => {
    await expectItFitsAboveTheBar(page)
  })
  test('the whole floor and what needs attention fit on one screen', async ({ page }) => {
    await expectEverythingOnOneScreen(page)
  })
  test('names on the map are shown whole, on two lines where they need it, the longest in smaller text', async ({ page }) => {
    await page.goto('/')
    await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
    // Each shown whole. "Dr. Dude and His Excellent Ray" is too long for two
    // lines at the map's size, and whole in smaller text.
    for (const [spoken, name] of [
      ['Blackout', 'Blackout'],
      ['Revenge From Mars', 'Revenge From Mars'],
      ['Medieval Madness', 'Medieval Madness'],
      ['Twilight Zone', 'Twilight Zone'],
      ['Eight Ball Deluxe Limited Edition', 'Eight Ball Deluxe'],
      ['Dr. Dude and His Excellent Ray', 'Dr. Dude and His Excellent Ray'],
    ]) {
      await expectShown(page, spoken, name)
    }
    const size = await tile(page, 'Blackout')
      .getByRole('button')
      .evaluate((element) => parseFloat(getComputedStyle(element).fontSize))
    expect(size).toBeGreaterThan(12)
  })
})

test.describe('on a phone held sideways', () => {
  test.use({ viewport: { width: 844, height: 390 } })
  test('the map still uses the full width', async ({ page }) => {
    await page.goto('/')
    await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
    const map = await floorMap(page).boundingBox()
    expect(map?.width).toBeGreaterThanOrEqual(844 - 32)
  })
})

// A wide screen held sideways: the map as tall as the screen allows, taller
// than it is wide, with what needs attention, the counts and the key beside it.
async function expectEverythingOnOneScreen(page: Page) {
  await page.goto('/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  const map = await floorMap(page).boundingBox()
  const list = await needsAttention(page).boundingBox()
  const counts = await page.getByRole('list', { name: 'Key' }).boundingBox()
  const bar = await page.getByRole('navigation', { name: 'Main' }).boundingBox()
  if (!map || !list || !counts || !bar) throw new Error('the map, list, key or bar is not on screen')
  expect(await page.evaluate(() => window.scrollY)).toBe(0)
  expect(map.y + map.height).toBeLessThanOrEqual(bar.y)
  expect(map.height).toBeGreaterThan(map.width)
  // Beside the map, and in view however many problems the fixture's play
  // has made: the first at least.
  expect(list.x).toBeGreaterThanOrEqual(map.x + map.width)
  const first = await needsAttention(page).getByRole('listitem').first().boundingBox()
  expect(first && first.y + first.height).toBeLessThanOrEqual(bar.y)
  expect(counts.x).toBeGreaterThanOrEqual(map.x + map.width)
}

for (const viewport of [
  { width: 2560, height: 1440 },
  { width: 3440, height: 1440 },
]) {
  test.describe(`on a big screen, ${viewport.width} × ${viewport.height}`, () => {
    test.use({ viewport })
    test('the map keeps a sensible size and shape, with everything on one screen', async ({ page }) => {
      await expectEverythingOnOneScreen(page)
      // A tile big enough to tap, not a slab.
      const blackout = await tile(page, 'Blackout').boundingBox()
      expect(blackout?.width).toBeLessThanOrEqual(160)
      expect(blackout?.height).toBeLessThanOrEqual(72)
    })

    test('a game’s sheet opens under the map, not across the screen from it', async ({ page }) => {
      await page.goto('/')
      await tile(page, 'Monopoly').getByRole('button').click()
      const open = await page.getByRole('dialog', { name: 'Monopoly' }).boundingBox()
      const map = await floorMap(page).boundingBox()
      if (!open || !map) throw new Error('the sheet or the map is not on screen')
      expect(open.width).toBeLessThanOrEqual(map.width)
      expect(Math.abs(open.x + open.width / 2 - (map.x + map.width / 2))).toBeLessThanOrEqual(2)
    })
  })
}

test.describe('on a tablet held upright', () => {
  test.use({ viewport: { width: 768, height: 1024 } })
  test('the map fits above the navigation bar', async ({ page }) => {
    await expectItFitsAboveTheBar(page)
  })
})

function openSheet(page: Page, name: string) {
  return tile(page, name).getByRole('button').click()
}

function sheet(page: Page, name: string) {
  return page.getByRole('dialog', { name })
}

/**
 * Presses a sheet's Off or Reboot. The fixture's games are played now and
 * then, and one in play asks first ("Turn it off anyway?"): answered yes.
 */
async function press(page: Page, actions: Locator, label: 'Off' | 'Reboot') {
  await actions.getByRole('button', { name: label }).click()
  const asks = page.getByRole('alertdialog')
  await expect(actions.getByRole('status').or(asks)).toBeVisible()
  if (await asks.isVisible()) await asks.getByRole('button', { name: label === 'Off' ? 'Turn off' : 'Reboot' }).click()
}

function needsAttention(page: Page) {
  return page.getByRole('region', { name: 'Needs attention' })
}

test.describe('needs attention', () => {
  test('a visitor sees the abandoned and no-draw games above the map, and no strips', async ({ page }) => {
    await page.goto('/')
    const list = needsAttention(page)
    await expect(list.getByRole('listitem').filter({ hasText: 'Comet' })).toContainText('Abandoned')
    await expect(list.getByRole('listitem').filter({ hasText: 'Blackout' })).toContainText('No draw')
    await expect(list).not.toContainText('Can’t reach')
    // Above the map, not beside it.
    const top = await list.boundingBox()
    const map = await floorMap(page).boundingBox()
    expect(top && map && top.y + top.height).toBeLessThanOrEqual(map?.y ?? 0)
    await expectNoAxeViolations(page)
  })

  test('signed in, an unreachable strip is listed with how many games it darkens', async ({ page }) => {
    await page.goto('/')
    await signIn(page)
    const strip = needsAttention(page).getByRole('listitem').filter({ hasText: /^Can’t reach / })
    await expect(strip).toContainText(/\d+ games?$/)
    await expectNoAxeViolations(page)
  })

  test.describe('on a tablet held upright', () => {
    test.use({ viewport: { width: 768, height: 1024 } })
    test('the list runs across the screen, not down it', async ({ page }) => {
      await page.goto('/')
      const rows = needsAttention(page).getByRole('listitem')
      await expect(rows.nth(1)).toBeVisible()
      const first = await rows.nth(0).boundingBox()
      const second = await rows.nth(1).boundingBox()
      expect(second?.y).toBe(first?.y)
    })
  })

  test("tapping a game in the list opens its sheet", async ({ page }) => {
    await page.goto('/')
    await needsAttention(page).getByRole('button', { name: /^Comet/ }).click()
    await expect(sheet(page, 'Comet')).toContainText('Abandoned')
  })
})

test.describe('counts and key', () => {
  test('below the map, the counts agree with the tiles, and the key has every colour', async ({ page }) => {
    await page.goto('/')
    await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
    const counts = page.getByRole('list', { name: 'Counts' })
    await expect(counts.getByRole('listitem').first()).toHaveText(/^\d+ on$/)
    // Playing, counted from the tiles' own names ("Medieval Madness, Playing"):
    // the same, since the fixture has every juice game on the map.
    const playing = await floorMap(page).getByRole('button', { name: /, Playing$/ }).count()
    await expect(counts.getByRole('listitem').nth(1)).toHaveText(`${playing} playing`)
    await expect(page.getByRole('list', { name: 'Key' }).getByRole('listitem')).toHaveCount(7)
    // Below the map, not beside it.
    const map = await floorMap(page).boundingBox()
    const top = await counts.boundingBox()
    expect(map && top && top.y).toBeGreaterThanOrEqual((map?.y ?? 0) + (map?.height ?? 0))
    await expectNoAxeViolations(page)
  })
})

test.describe('tapping a game', () => {
  test('a visitor sees its status, not its strip or outlet, and goes on to its page', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    const comet = sheet(page, 'Comet')
    await expect(comet).toContainText('Abandoned')
    await expect(comet).not.toContainText('Strip')
    await expectNoAxeViolations(page)
    await comet.getByRole('link', { name: 'Comet' }).click()
    await expect(page).toHaveURL(/\/m\/M\d+$/)
    await expect(page.getByRole('heading', { level: 1, name: 'Comet' })).toBeVisible()
    // Back from the game page: the sheet is open as it was left.
    await page.goBack()
    await expect(sheet(page, 'Comet')).toBeVisible()
  })

  test('signed in, the sheet says which strip and outlet', async ({ page }) => {
    await page.goto('/')
    await signIn(page)
    await openSheet(page, 'Comet')
    // Where it is plugged in leads to its strip's page.
    await sheet(page, 'Comet').getByRole('link', { name: /Strip .+ · outlet \d+/ }).click()
    await expect(page).toHaveURL(/\/outlets\/E2ESTRIP/)
    await expect(page.getByRole('heading', { level: 1, name: 'double row, front half' })).toBeVisible()
    await expectNoAxeViolations(page)
  })

  test('a game juice does not monitor says so, and leads nowhere', async ({ page }) => {
    await page.goto('/')
    // The tile says "Sports Zone"; the sheet has FlipFix's whole name.
    await openSheet(page, 'Sports Zone')
    const zone = sheet(page, 'The Sports Zone')
    await expect(zone).toContainText('juice doesn’t monitor this game')
    await expect(zone.getByRole('link')).toHaveCount(0)
  })

  test('back closes the sheet and stays on the hub', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    await expect(page).toHaveURL(/\?game=M\d+$/)
    await page.goBack()
    await expect(sheet(page, 'Comet')).toBeHidden()
    await expect(page).toHaveURL(/:\d+\/$/)
    await expect(floorMap(page)).toBeVisible()
  })

  test('tapping another game switches the sheet to it; back still goes to the hub', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    await expect(sheet(page, 'Comet')).toBeVisible()
    // Duck Locker stands top left, above the sheet.
    await openSheet(page, 'Duck Locker')
    await expect(sheet(page, 'Duck Locker')).toBeVisible()
    await expect(page.getByRole('dialog')).toHaveCount(1)
    await page.goBack()
    await expect(page.getByRole('dialog')).toHaveCount(0)
    await expect(page).toHaveURL(/:\d+\/$/)
  })

  test('a game in the last row opens above the sheet, and the bottom bar stays in reach', async ({ page }) => {
    await page.goto('/')
    await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
    // Pachinko stands in the room's last row. Put it just above the bottom
    // bar, where the sheet will open over it, as a thumb scrolling down would.
    const pachinko = tile(page, 'Type II Pachinko').getByRole('button')
    await pachinko.evaluate((element) => {
      if (!(element instanceof HTMLElement)) return
      element.style.scrollMarginBottom = 'calc(var(--nav-bar) + 4px)'
      element.scrollIntoView({ block: 'end' })
      element.style.scrollMarginBottom = ''
    })
    const before = await page.evaluate(() => window.scrollY)
    await pachinko.click()
    // Measured once the sheet has slid in and the page has scrolled the game
    // clear of it, and no further than that.
    await expect(async () => {
      const open = await sheet(page, 'Type II Pachinko').boundingBox()
      const game = await tile(page, 'Type II Pachinko').boundingBox()
      const bar = await page.getByRole('navigation', { name: 'Main' }).boundingBox()
      if (!open || !game || !bar) throw new Error('the sheet, the tile or the bar is not on screen')
      expect(await page.evaluate(() => window.scrollY)).toBeGreaterThan(before)
      expect(game.y + game.height).toBeLessThanOrEqual(open.y)
      expect(open.y - (game.y + game.height)).toBeLessThanOrEqual(16)
      expect(open.y + open.height).toBeLessThanOrEqual(bar.y)
    }).toPass()
    // The page goes no further than it needs to: scrolled to its end, what is
    // under the map ends just above the sheet, with no empty space between.
    await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight))
    await expect(async () => {
      const open = await sheet(page, 'Type II Pachinko').boundingBox()
      const end = await page.getByRole('list', { name: 'Key' }).boundingBox()
      if (!open || !end) throw new Error('the sheet or the key is not on screen')
      expect(end.y + end.height).toBeLessThanOrEqual(open.y)
      expect(open.y - (end.y + end.height)).toBeLessThanOrEqual(16)
    }).toPass()
  })

  test('closing the sheet leaves the page where it is, scrolled to the end', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Type II Pachinko')
    await expect(sheet(page, 'Type II Pachinko')).toBeVisible()
    await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight))
    const before = await page.evaluate(() => window.scrollY)
    await sheet(page, 'Type II Pachinko').getByRole('button', { name: 'Close' }).click()
    await expect(sheet(page, 'Type II Pachinko')).toBeHidden()
    await page.waitForTimeout(300)
    expect(await page.evaluate(() => window.scrollY)).toBe(before)
  })

  test('closing the sheet leaves the page where it is, scrolled away from the game', async ({ page }) => {
    await page.goto('/')
    await needsAttention(page).getByRole('button', { name: /^Comet/ }).click()
    await expect(sheet(page, 'Comet')).toBeVisible()
    // Down the map, the list that opened it scrolled out of view.
    await page.evaluate(() => window.scrollBy(0, 400))
    const before = await page.evaluate(() => window.scrollY)
    await sheet(page, 'Comet').getByRole('button', { name: 'Close' }).click()
    await expect(sheet(page, 'Comet')).toBeHidden()
    await page.waitForTimeout(300)
    expect(await page.evaluate(() => window.scrollY)).toBe(before)
  })

  test('back with a sheet open, as the phone’s gesture does, leaves the page where it is', async ({ page }) => {
    await page.goto('/')
    await needsAttention(page).getByRole('button', { name: /^Comet/ }).click()
    await expect(sheet(page, 'Comet')).toBeVisible()
    await page.evaluate(() => window.scrollBy(0, 400))
    const before = await page.evaluate(() => window.scrollY)
    await page.goBack()
    await expect(sheet(page, 'Comet')).toBeHidden()
    await page.waitForTimeout(300)
    expect(await page.evaluate(() => window.scrollY)).toBe(before)
  })

  test('back from a game’s page, reached from its sheet, finds the hub where it was', async ({ page }) => {
    await page.goto('/')
    await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
    await page.evaluate(() => window.scrollTo(0, 300))
    await openSheet(page, 'Monopoly')
    await expect(sheet(page, 'Monopoly')).toBeVisible()
    const before = await page.evaluate(() => window.scrollY)
    expect(before).toBeGreaterThan(0)
    await sheet(page, 'Monopoly').getByRole('link', { name: 'Monopoly' }).click()
    await expect(page).toHaveURL(/\/m\//)
    await page.evaluate(() => window.scrollTo(0, 0))
    await page.goBack()
    await expect(sheet(page, 'Monopoly')).toBeVisible()
    await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(before)
  })

  test('other pages’ back still finds its place after a sheet was open', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    await expect(sheet(page, 'Comet')).toBeVisible()
    await page.getByRole('navigation', { name: 'Main' }).getByRole('link', { name: 'Games' }).click()
    const list = page.getByRole('list', { name: 'Games' })
    await expect(list).toBeVisible()
    const last = list.getByRole('link').last()
    await last.scrollIntoViewIfNeeded()
    const before = await page.evaluate(() => window.scrollY)
    expect(before).toBeGreaterThan(0)
    await last.click()
    await expect(page).toHaveURL(/\/m\//)
    // Read from the top, so only the browser's memory of the list can put it back.
    await page.evaluate(() => window.scrollTo(0, 0))
    await page.goBack()
    await expect(list).toBeVisible()
    await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(before)
  })

  test('the bottom bar works with a sheet open', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    await expect(sheet(page, 'Comet')).toBeVisible()
    await page.getByRole('navigation', { name: 'Main' }).getByRole('link', { name: 'Games' }).click()
    await expect(page).toHaveURL(/\/games$/)
  })

  test('the close button closes it', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Comet')
    await sheet(page, 'Comet').getByRole('button', { name: 'Close' }).click()
    await expect(sheet(page, 'Comet')).toBeHidden()
    await expect(page).toHaveURL(/:\d+\/$/)
  })
})

test.describe('switching Medieval Madness', () => {
  // Every test here switches the same game: one at a time.
  test.describe.configure({ mode: 'serial' })
  test.afterEach(async ({ request }) => {
    await power(request, true)
  })

  test('a game switched off elsewhere changes colour on the map without a reload', async ({ page, request }) => {
    // The seeded readings can leave any game off: start from on.
    await power(request, true)
    await page.goto('/')
    const madness = tile(page, 'Medieval Madness')
    await expect(madness).not.toContainText('Off')
    await power(request, false)
    await expect(madness).toContainText('Off')
    await power(request, true)
    await expect(madness).not.toContainText('Off')
  })

  test('an open sheet follows the game live', async ({ page, request }) => {
    await power(request, true)
    await page.goto('/')
    await openSheet(page, 'Medieval Madness')
    const madness = sheet(page, 'Medieval Madness')
    await expect(madness).not.toContainText('Off')
    await power(request, false)
    await expect(madness).toContainText('Off')
  })

  test('signed in, a game is switched off and on from its sheet, and its tile follows', async ({ page, request }) => {
    await power(request, true)
    await page.goto('/')
    await signIn(page)
    await openSheet(page, 'Medieval Madness')
    const actions = sheet(page, 'Medieval Madness').getByRole('region', { name: 'Actions' })
    await expect(actions.getByRole('button', { name: 'On' })).toBeDisabled()
    await press(page, actions, 'Off')
    await expect(actions.getByRole('status')).toHaveText('Turned off')
    await expect(tile(page, 'Medieval Madness')).toContainText('Off')
    await expect(actions.getByRole('button', { name: 'Off' })).toBeDisabled()
    await expectNoAxeViolations(page)
    await actions.getByRole('button', { name: 'On' }).click()
    await expect(actions.getByRole('status')).toHaveText('Turned on')
    await expect(tile(page, 'Medieval Madness')).not.toContainText('Off')
  })

  test('a reboot from the sheet goes off and comes back on', async ({ page, request }) => {
    await power(request, true)
    await page.goto('/')
    await signIn(page)
    await openSheet(page, 'Medieval Madness')
    const actions = sheet(page, 'Medieval Madness').getByRole('region', { name: 'Actions' })
    await press(page, actions, 'Reboot')
    await expect(actions.getByRole('status')).toContainText('Rebooting…')
    await expect(actions.getByRole('status')).toHaveText('Rebooted', { timeout: 15_000 })
  })

  test('a visitor has no way to switch a game from its sheet', async ({ page }) => {
    await page.goto('/')
    await openSheet(page, 'Medieval Madness')
    await expect(sheet(page, 'Medieval Madness')).toBeVisible()
    await expect(sheet(page, 'Medieval Madness').getByRole('region', { name: 'Actions' })).toHaveCount(0)
  })

  test('the whole sheet fits on the smallest phone, signed in', async ({ page }) => {
    await page.setViewportSize({ width: 375, height: 667 })
    await page.goto('/')
    await signIn(page)
    await openSheet(page, 'Medieval Madness')
    const open = sheet(page, 'Medieval Madness')
    await expect(open.getByRole('button', { name: 'Reboot' })).toBeVisible()
    // Nothing to scroll inside it.
    expect(await open.evaluate((element) => element.scrollHeight <= element.clientHeight)).toBe(true)
  })

  test('four buttons across the narrowest phone each show their whole label', async ({ page }) => {
    await page.setViewportSize({ width: 360, height: 740 })
    await page.goto('/')
    await signIn(page)
    await openSheet(page, 'Medieval Madness')
    const buttons = sheet(page, 'Medieval Madness').getByRole('region', { name: 'Actions' }).getByRole('button')
    await expect(buttons).toHaveCount(4)
    const clipped = await buttons.evaluateAll((all) =>
      all.filter((button) => button.scrollWidth > button.clientWidth).map((button) => button.textContent),
    )
    expect(clipped).toEqual([])
  })
})
