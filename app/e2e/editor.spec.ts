import { expect, test, type APIRequestContext, type Locator, type Page } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// The floor map editor (docs/app-v2/floor_map.md, "Editing the map"). It
// changes the fixture server's one layout, which the hub's tests read, so it
// runs in a project of its own after them (playwright.config.ts), one test at
// a time, and puts the layout back when it is done.
//
// Each test starts from the fixture's layout with three of its games moved
// into column B, which the production room leaves empty but for B9. All three
// are games juice has no outlet for, so nothing else in the run switches them.
test.describe.configure({ mode: 'serial' })

const BAGATELLE = { asset_id: 'M0045', name: 'Classic Pin Bagatelle' }
const BALLYHOO = { asset_id: 'M0001', name: 'Ballyhoo' }
const SPACE_CADET = { asset_id: 'M0039', name: 'Space Cadet 3D' }

type Place = { asset_id: string; column: number; row: number }
type FloorMap = { columns: number; rows: number; places: Place[]; version: string }

let original: Place[] = []

async function readMap(request: APIRequestContext): Promise<FloorMap> {
  const response = await request.get('/api/v2/floor-map')
  expect(response.status()).toBe(200)
  return (await response.json()) as FloorMap
}

/** Saves a layout through the API, as another operator would. */
async function save(request: APIRequestContext, places: Place[]) {
  await request.get('/login')
  const { version } = await readMap(request)
  const response = await request.put('/api/v2/floor-map', {
    data: { version, places: places.map(({ asset_id, column, row }) => ({ asset_id, column, row })) },
  })
  expect(response.status(), await response.text()).toBe(200)
}

/** The fixture's layout, with the given games moved to the given spots ("B2"). */
function layoutWith(moves: Record<string, string>): Place[] {
  const moved = Object.entries(moves).map(([asset_id, spot]) => ({
    asset_id,
    column: 'ABCDEF'.indexOf(spot.charAt(0)) + 1,
    row: Number(spot.slice(1)),
  }))
  return [...original.filter((p) => !(p.asset_id in moves)), ...moved]
}

test.beforeAll(async ({ request }) => {
  original = (await readMap(request)).places
})

test.afterAll(async ({ request }) => {
  await save(request, original)
})

async function openEditor(page: Page) {
  await page.goto('/')
  await signIn(page)
  await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).click()
  await page.getByRole('menuitem', { name: 'Edit floor map' }).click()
  await expect(page.getByRole('heading', { name: 'Edit floor map' })).toBeVisible()
  await expect(editor(page).getByRole('listitem')).toHaveCount(6 * 18)
}

function editor(page: Page) {
  return page.getByRole('list', { name: 'Floor map editor' })
}

/** A game's tile in the editor; its name says where it stands ("Ballyhoo, B3"). */
function game(page: Page, name: string) {
  return editor(page).getByRole('button', { name: new RegExp(`^${name}, `) })
}

function spot(page: Page, name: string) {
  return editor(page).getByRole('button', { name: `Empty spot ${name}` })
}

async function expectAt(page: Page, name: string, where: string) {
  await expect(game(page, name)).toHaveAccessibleName(new RegExp(`^${name}, ${where}(,|$)`))
}

async function center(target: Locator) {
  const box = await target.boundingBox()
  if (!box) throw new Error('not on the page')
  return { x: box.x + box.width / 2, y: box.y + box.height / 2 }
}

// How near the top of the screen, or the bars at its bottom, a dragging
// pointer scrolls the page (SCROLL_EDGE in src/domain/floorEdit.ts).
const SCROLL_EDGE = 72

/** Where the bars fixed to the bottom of the screen begin: the draft's, standing on the bottom navigation. */
async function barsTop(page: Page): Promise<number> {
  return page.getByRole('status', { name: 'Draft' }).evaluate((element) => {
    for (let at: Element | null = element; at; at = at.parentElement) {
      if (getComputedStyle(at).position === 'sticky') return at.getBoundingClientRect().top
    }
    return window.innerHeight
  })
}

/**
 * Moves the pointer onto `target` the way a person does when it is off the
 * screen: holds it at the edge the target lies past, letting the page scroll,
 * until the target is in view and the pointer can rest on it without the
 * page scrolling on (or the page can scroll no further that way), then goes
 * to it.
 */
async function reach(page: Page, target: Locator, moveTo: (x: number, y: number) => Promise<void>) {
  const width = page.viewportSize()?.width ?? 390
  for (let i = 0; i < 200; i++) {
    const box = await target.boundingBox()
    const bottom = await barsTop(page)
    const { atTop, atEnd } = await page.evaluate(() => ({
      atTop: window.scrollY <= 0,
      atEnd: window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1,
    }))
    if (box) {
      const middle = box.y + box.height / 2
      const clearOfTop = middle >= SCROLL_EDGE || atTop
      const clearOfBottom = (middle <= bottom - SCROLL_EDGE || atEnd) && box.y + box.height <= bottom
      if (box.y >= 0 && clearOfTop && clearOfBottom) {
        // Park beside the map, mid-screen, where nothing scrolls or is
        // previewed, and measure again once the page has stopped: on the way
        // in from the edge, the page goes on scrolling under the pointer.
        await moveTo(2, (bottom + SCROLL_EDGE) / 2)
        await page.waitForTimeout(150)
        const settled = await target.boundingBox()
        if (settled && settled.y >= 0 && settled.y + settled.height <= bottom) {
          await moveTo(settled.x + settled.width / 2, settled.y + settled.height / 2)
          return
        }
        continue
      }
    }
    const above = box !== null && box.y + box.height / 2 < SCROLL_EDGE
    await moveTo(width / 2, above ? 4 : bottom + 4)
    await page.waitForTimeout(50)
  }
  throw new Error('the page never scrolled the target into view')
}

/**
 * Scrolls a game to the middle of the screen (or as near as the page goes),
 * as a person does before reaching for it, and waits for it to stay there:
 * the screen may still be settling after the navigation that opened it.
 */
async function bringIntoView(target: Locator) {
  await expect(async () => {
    await target.evaluate((element) => element.scrollIntoView({ block: 'center' }))
    await target.page().waitForTimeout(100)
    await expect(target).toBeInViewport({ ratio: 1 })
  }).toPass()
}

async function mouseDrag(page: Page, from: Locator, to: Locator) {
  await bringIntoView(from)
  const start = await center(from)
  await page.mouse.move(start.x, start.y)
  await page.mouse.down()
  await page.mouse.move(start.x + 6, start.y + 6, { steps: 3 })
  await reach(page, to, (x, y) => page.mouse.move(x, y, { steps: 4 }))
  await page.mouse.up()
}

/** A finger: press, hold still until the game lifts, then move, through Chromium's touch input. */
async function touchDrag(page: Page, from: Locator, to: Locator) {
  await bringIntoView(from)
  const cdp = await page.context().newCDPSession(page)
  const touch = (type: 'touchStart' | 'touchMove' | 'touchEnd', x = 0, y = 0) =>
    cdp.send('Input.dispatchTouchEvent', { type, touchPoints: type === 'touchEnd' ? [] : [{ x, y }] })
  const start = await center(from)
  let at = start
  await touch('touchStart', start.x, start.y)
  await page.waitForTimeout(600)
  await reach(page, to, async (x, y) => {
    // A finger moves in small steps, not a jump.
    for (let step = 1; step <= 4; step++) {
      await touch('touchMove', at.x + ((x - at.x) * step) / 4, at.y + ((y - at.y) * step) / 4)
    }
    at = { x, y }
  })
  await touch('touchEnd')
}

test('a visitor is asked to sign in, and has no editor in reach', async ({ page }) => {
  await page.goto('/floor-map/edit')
  await expect(page.getByRole('heading', { name: 'Edit floor map' })).toBeVisible()
  await expect(page.getByText('Sign in to edit the floor map.')).toBeVisible()
  await expect(editor(page)).toHaveCount(0)
  await expect(navBar(page)).toBeVisible()
})

test('dragging a game onto another pushes the line in front of it, then saves', async ({ page, browser, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2', [BALLYHOO.asset_id]: 'B3', [SPACE_CADET.asset_id]: 'B4' }))
  // The hub is open elsewhere, as on the front-desk tablet, and must follow the save.
  const tablet = await browser.newPage({ viewport: { width: 1180, height: 820 } })
  await tablet.goto('/')
  const tabletMap = tablet.getByRole('list', { name: 'Floor map' })
  await expect(tabletMap.getByRole('listitem')).toHaveCount(40)

  await openEditor(page)
  await expectNoAxeViolations(page)
  await expectAt(page, BAGATELLE.name, 'B2')

  await mouseDrag(page, game(page, BAGATELLE.name), game(page, BALLYHOO.name))
  await expectAt(page, BAGATELLE.name, 'B3, changed')
  await expectAt(page, BALLYHOO.name, 'B4, changed')
  await expectAt(page, SPACE_CADET.name, 'B5, changed')
  await expect(spot(page, 'B2')).toBeVisible()
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('3 changes, not saved')

  await page.getByRole('button', { name: 'Review' }).click()
  const review = page.getByRole('dialog', { name: 'Save 3 changes?' })
  await expect(review.getByRole('listitem')).toHaveText([
    /Classic Pin Bagatelle\s*B2 → B3/,
    /Ballyhoo\s*B3 → B4/,
    /Space Cadet 3D\s*B4 → B5/,
  ])
  await review.getByRole('button', { name: 'Save' }).click()
  // The review becomes the saved sheet: no outlet changed, as none was asked for.
  const saved = page.getByRole('dialog', { name: 'Saved' })
  await expect(saved).toContainText('Saved. 3 changes on the map for everyone.')
  await expect(saved.getByRole('list', { name: 'Outlet changes' })).toHaveCount(0)
  await saved.getByRole('button', { name: 'Done' }).click()
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('Saved')
  await expectAt(page, BAGATELLE.name, 'B3')

  // Saved: the tablet's map moves without a reload, and a reload of the editor keeps it.
  await expect(
    tabletMap.getByRole('listitem').filter({ hasText: 'Space Cadet 3D' }),
  ).toHaveCSS('grid-row-start', '5')
  await page.reload()
  await expectAt(page, SPACE_CADET.name, 'B5')
  await tablet.close()
})

test('a push that would reach the wall is refused, and says so before the pointer lets go', async ({ page, request }) => {
  await save(
    request,
    layoutWith({ [BAGATELLE.asset_id]: 'B15', [BALLYHOO.asset_id]: 'B16', [SPACE_CADET.asset_id]: 'B17' }),
  )
  await openEditor(page)
  // B18 empty: one down pushes Ballyhoo and Space Cadet 3D down one each. Fill it
  // first, by dragging Space Cadet 3D there, so the line meets the wall.
  await mouseDrag(page, game(page, SPACE_CADET.name), spot(page, 'B18'))
  await expectAt(page, SPACE_CADET.name, 'B18, changed')
  await mouseDrag(page, game(page, BALLYHOO.name), spot(page, 'B17'))
  await expectAt(page, BALLYHOO.name, 'B17, changed')
  // Now B15, B17, B18, with B16 empty: drag Bagatelle onto Ballyhoo, and hold it there.
  await bringIntoView(game(page, BAGATELLE.name))
  const start = await center(game(page, BAGATELLE.name))
  const onto = await center(game(page, BALLYHOO.name))
  await page.mouse.move(start.x, start.y)
  await page.mouse.down()
  await page.mouse.move(onto.x, onto.y, { steps: 5 })
  // Said while still held: the refusal is the preview's, not the drop's.
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('Can’t move Space Cadet 3D: it is against the wall.')
  await page.mouse.up()
  await expectAt(page, BAGATELLE.name, 'B15')
  await expectAt(page, BALLYHOO.name, 'B17, changed')
})

test('a finger drags a game to a spot off the screen, the page scrolling under it', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  await expect(spot(page, 'E18')).not.toBeInViewport()
  await touchDrag(page, game(page, BAGATELLE.name), spot(page, 'E18'))
  await expectAt(page, BAGATELLE.name, 'E18, changed')
})

test('a mouse drags a game to a spot off the screen, the page scrolling under it', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B18' }))
  await openEditor(page)
  await bringIntoView(game(page, BAGATELLE.name))
  await expect(spot(page, 'B2')).not.toBeInViewport()
  await mouseDrag(page, game(page, BAGATELLE.name), spot(page, 'B2'))
  await expectAt(page, BAGATELLE.name, 'B2, changed')
})

test('a swipe across a game scrolls the page and moves nothing', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B6' }))
  await openEditor(page)
  const cdp = await page.context().newCDPSession(page)
  const { x, y } = await center(game(page, BAGATELLE.name))
  await cdp.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x, y }] })
  for (let step = 1; step <= 8; step++) {
    await cdp.send('Input.dispatchTouchEvent', { type: 'touchMove', touchPoints: [{ x, y: y - step * 40 }] })
  }
  await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] })
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBeGreaterThan(0)
  await expectAt(page, BAGATELLE.name, 'B6')
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('No changes')
})

test('Escape, or letting go off the map, puts a dragged game back', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  const start = await center(game(page, BAGATELLE.name))
  const target = await center(spot(page, 'C3'))

  // The game is lifted, and drawn where it would land, before each is let go.
  const landing = editor(page).getByRole('button', { name: `${BAGATELLE.name}, C3, changed` })

  await page.mouse.move(start.x, start.y)
  await page.mouse.down()
  await page.mouse.move(target.x, target.y, { steps: 5 })
  await expect(landing).toBeVisible()
  await page.keyboard.press('Escape')
  await page.mouse.up()
  await expect(landing).toHaveCount(0)
  await expectAt(page, BAGATELLE.name, 'B2')

  await page.mouse.move(start.x, start.y)
  await page.mouse.down()
  await page.mouse.move(target.x, target.y, { steps: 5 })
  await expect(landing).toBeVisible()
  await page.mouse.move(2, target.y, { steps: 5 })
  await expect(landing).toHaveCount(0)
  await page.mouse.up()
  await expectAt(page, BAGATELLE.name, 'B2')
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('No changes')
})

test('a finger held on a game and let go where it stands neither moves it nor picks it', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  const cdp = await page.context().newCDPSession(page)
  const { x, y } = await center(game(page, BAGATELLE.name))
  // Longer than the hold that lifts it, shorter than Chrome's long press.
  await cdp.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [{ x, y }] })
  await page.waitForTimeout(400)
  await cdp.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] })
  await page.waitForTimeout(300)
  await expect(page.getByRole('button', { name: 'Take off map' })).toHaveCount(0)
  await expectAt(page, BAGATELLE.name, 'B2')

  // And a tap still picks it.
  await game(page, BAGATELLE.name).tap()
  await expect(page.getByRole('button', { name: 'Take off map' })).toBeVisible()
})

test('a second finger neither drops a lifted game nor takes it over', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  const cdp = await page.context().newCDPSession(page)
  const touch = (type: 'touchStart' | 'touchMove' | 'touchEnd', touchPoints: { x: number; y: number; id: number }[]) =>
    cdp.send('Input.dispatchTouchEvent', { type, touchPoints })
  const from = await center(game(page, BAGATELLE.name))
  const to = await center(spot(page, 'E3'))
  const thumb = await center(spot(page, 'F2'))

  await touch('touchStart', [{ ...from, id: 1 }])
  await page.waitForTimeout(500)
  await touch('touchMove', [{ x: from.x + 10, y: from.y + 10, id: 1 }])
  // A thumb brushes the screen and lifts again, as the first finger holds still.
  await touch('touchStart', [{ x: from.x + 10, y: from.y + 10, id: 1 }, { ...thumb, id: 2 }])
  await touch('touchMove', [{ x: from.x + 10, y: from.y + 10, id: 1 }, { x: thumb.x - 20, y: thumb.y, id: 2 }])
  // The thumb moving is not the game moving: it is shown nowhere near the thumb.
  await expect(editor(page).getByRole('button', { name: new RegExp(`^${BAGATELLE.name}, [EF]`) })).toHaveCount(0)
  // Chrome's input protocol takes the points released: the thumb's.
  await touch('touchEnd', [{ x: thumb.x - 20, y: thumb.y, id: 2 }])
  // Still lifted, and still following the first finger.
  for (let step = 1; step <= 4; step++) {
    await touch('touchMove', [{ x: from.x + ((to.x - from.x) * step) / 4, y: from.y + ((to.y - from.y) * step) / 4, id: 1 }])
  }
  await touch('touchEnd', [])
  await expectAt(page, BAGATELLE.name, 'E3, changed')
})

test('after a drag, the next tap on an empty spot asks what to put there', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  const picker = page.getByRole('dialog', { name: 'Put a game at E3' })

  // A finger's drag: the browser sends no click after it to swallow.
  await touchDrag(page, game(page, BAGATELLE.name), spot(page, 'C2'))
  await expectAt(page, BAGATELLE.name, 'C2, changed')
  await spot(page, 'E3').tap()
  await expect(picker).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(picker).toHaveCount(0)

  // A mouse's, let go off the map: its click lands outside it.
  const start = await center(game(page, BAGATELLE.name))
  await page.mouse.move(start.x, start.y)
  await page.mouse.down()
  await page.mouse.move(start.x + 30, start.y + 30, { steps: 5 })
  await page.mouse.move(2, start.y, { steps: 5 })
  await page.mouse.up()
  await spot(page, 'E3').click()
  await expect(picker).toBeVisible()
})

test('every spot is at least 44 px square on the front-desk tablet', async ({ page, request }) => {
  await save(request, original)
  await page.setViewportSize({ width: 1024, height: 768 })
  await openEditor(page)
  const box = await spot(page, 'B2').boundingBox()
  expect(box?.height).toBeGreaterThanOrEqual(44)
  expect(box?.width).toBeGreaterThanOrEqual(44)
})

test('a game is taken off the map, put back from the list, and undone', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)

  await game(page, BAGATELLE.name).click()
  await page.getByRole('button', { name: 'Take off map' }).click()
  await expect(game(page, BAGATELLE.name)).toHaveCount(0)

  await spot(page, 'C4').click()
  const picker = page.getByRole('dialog', { name: 'Put a game at C4' })
  await picker.getByRole('searchbox', { name: 'Find a game' }).fill('bagat')
  await picker.getByRole('button', { name: /Classic Pin Bagatelle/ }).click()
  await expectAt(page, BAGATELLE.name, 'C4, changed')

  // A game already on the map, chosen from the list, moves to the spot: a way to move without dragging.
  await spot(page, 'C5').click()
  await page.getByRole('dialog', { name: 'Put a game at C5' }).getByRole('button', { name: /Ballyhoo/ }).click()
  await expectAt(page, BALLYHOO.name, 'C5, changed')

  await page.getByRole('button', { name: 'Undo' }).click()
  await expect(game(page, BALLYHOO.name)).not.toHaveAccessibleName(/C5/)
  await page.getByRole('button', { name: 'Discard' }).click()
  await expectAt(page, BAGATELLE.name, 'B2')
  await expect(page.getByRole('status', { name: 'Draft' })).toContainText('No changes')
})

test('someone else saving the map first is said at once, and nothing is lost by starting again from theirs', async ({
  page,
  request,
}) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2', [BALLYHOO.asset_id]: 'B3' }))
  await openEditor(page)
  await mouseDrag(page, game(page, BAGATELLE.name), spot(page, 'C2'))

  // Meanwhile, someone else moves Ballyhoo, and their editor saves first.
  // The stream says so, and the draft can't be saved over theirs. (A save
  // that races theirs is refused by the server: FloorMapEditor.test.tsx.)
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2', [BALLYHOO.asset_id]: 'D3' }))
  await expect(page.getByRole('alert')).toContainText('Someone saved the floor map since you started.')
  await expect(page.getByRole('button', { name: 'Review' })).toBeDisabled()
  await expectAt(page, BAGATELLE.name, 'C2, changed')
  await page.getByRole('button', { name: 'Start again from theirs' }).click()
  await expectAt(page, BALLYHOO.name, 'D3')
  await expectAt(page, BAGATELLE.name, 'B2')
})

test('leaving with changes not saved asks first', async ({ page, request }) => {
  await save(request, layoutWith({ [BAGATELLE.asset_id]: 'B2' }))
  await openEditor(page)
  await mouseDrag(page, game(page, BAGATELLE.name), spot(page, 'C2'))
  await navBar(page).getByRole('link', { name: 'Home' }).click()
  const ask = page.getByRole('alertdialog', { name: 'Leave without saving?' })
  await ask.getByRole('button', { name: 'Keep editing' }).click()
  await expectAt(page, BAGATELLE.name, 'C2, changed')
  await navBar(page).getByRole('link', { name: 'Home' }).click()
  await page.getByRole('alertdialog', { name: 'Leave without saving?' }).getByRole('button', { name: 'Leave' }).click()
  await expect(page.getByRole('list', { name: 'Floor map' })).toBeVisible()
})
