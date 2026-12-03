import { expect, test, type APIRequestContext, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// The hub's floor map (docs/app-v2/floor_map.md). The fixture puts its 31
// machines in the production room's spots, and nine games juice has no outlet
// for after them (tests/e2e/seed.py, UNMONITORED_GAMES): 40 tiles.
// `--with-problems` makes Blackout No draw, Comet Abandoned and The Addams
// Family Unreachable for the whole run.

// Jurassic Park (M0018) is this file's machine: nothing else switches it, and
// it isn't on the strip `--with-problems` makes unreachable.
const JURASSIC_PARK = 'M0018'

function floorMap(page: Page) {
  return page.getByRole('list', { name: 'Floor map' })
}

function tile(page: Page, name: string) {
  return floorMap(page).getByRole('listitem').filter({ hasText: name })
}

async function power(request: APIRequestContext, on: boolean) {
  await request.get('/login')
  const response = await request.post(`/api/v2/machines/${JURASSIC_PARK}/power`, { data: { on } })
  expect(response.status()).toBe(202)
}

async function expectTheMap(page: Page) {
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  // Read in the room's order: by row, then column. Blackout stands top left.
  await expect(floorMap(page).getByRole('listitem').first()).toContainText('Blackout')
  await expect(tile(page, 'Blackout')).toContainText('No draw')
  await expect(tile(page, 'Comet')).toContainText('Abandoned')
  await expect(tile(page, 'The Addams Family')).toContainText('Unreachable')
  // A game juice has no outlet for: on the map, with no status.
  await expect(tile(page, 'The Sports Zone')).toContainText('not monitored by juice')
  // FlipFix's short name, when it has one.
  await expect(tile(page, 'Fireball (Home)')).toBeVisible()
  // For now a tile does nothing when tapped (step 3 brings the sheet).
  await expect(floorMap(page).getByRole('link')).toHaveCount(0)
  await expect(floorMap(page).getByRole('button')).toHaveCount(0)
}

test('a visitor sees every game in its place on the hub', async ({ page }) => {
  await page.goto('/app/')
  await expectTheMap(page)
  await expectNoAxeViolations(page)
})

test('signed in, the map is the same', async ({ page }) => {
  await page.goto('/app/')
  await signIn(page)
  await expectTheMap(page)
  await expectNoAxeViolations(page)
})

test('on a phone the map uses the full width', async ({ page }) => {
  await page.goto('/app/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  const map = await floorMap(page).boundingBox()
  const width = page.viewportSize()?.width
  expect(map?.x).toBe(0)
  expect(map?.width).toBe(width)
})

async function expectItFitsAboveTheBar(page: Page) {
  await page.goto('/app/')
  await expect(floorMap(page).getByRole('listitem')).toHaveCount(40)
  const map = await floorMap(page).boundingBox()
  const bar = await page.getByRole('navigation', { name: 'Main' }).boundingBox()
  expect(map && bar && map.y + map.height).toBeLessThanOrEqual(bar?.y ?? 0)
}

test('on a phone the map on its own fits above the navigation bar', async ({ page }) => {
  await expectItFitsAboveTheBar(page)
})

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
})

test.describe('on a tablet held upright', () => {
  test.use({ viewport: { width: 768, height: 1024 } })
  test('the map fits above the navigation bar', async ({ page }) => {
    await expectItFitsAboveTheBar(page)
  })
})

test.describe('live', () => {
  test.afterEach(async ({ request }) => {
    await power(request, true)
  })

  test('a game switched off elsewhere changes colour on the map without a reload', async ({ page, request }) => {
    // The seeded readings can leave any machine off: start from on.
    await power(request, true)
    await page.goto('/app/')
    const jurassic = tile(page, 'Jurassic Park')
    await expect(jurassic).not.toContainText('Off')
    await power(request, false)
    await expect(jurassic).toContainText('Off')
    await power(request, true)
    await expect(jurassic).not.toContainText('Off')
  })
})
