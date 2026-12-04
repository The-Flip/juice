import { devices, expect, test, type APIRequestContext, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Turn all on / Turn all off at the bottom of the hub (IA §3 item 5). These
// switch the whole floor, so they run in their own project, after every other
// spec has finished with it (playwright.config.ts), and one at a time.
test.describe.configure({ mode: 'serial' })

// The floor back as it was, or as near: everything on.
test.afterAll(async ({ request }: { request: APIRequestContext }) => {
  await request.get('/login')
  await expect.poll(async () => (await (await request.get('/api/v2/operations/current')).json()).operation, { timeout: 90_000 }).toBeNull()
  const started = await request.post('/api/v2/operations', { data: { kind: 'all_on' } })
  expect([202, 409]).toContain(started.status())
  await expect.poll(async () => (await (await request.get('/api/v2/operations/current')).json()).operation, { timeout: 90_000 }).toBeNull()
})

// A second phone, its own cookies and storage.
const PHONE_CONTEXT = { ...devices['Pixel 7'], viewport: { width: 390, height: 844 } }

function openAndClose(page: Page) {
  return page.getByRole('region', { name: 'Open and close' })
}

test('a visitor sees no way to switch the whole floor', async ({ page }) => {
  await page.goto('/app/')
  await expect(page.getByRole('list', { name: 'Floor map' })).toBeVisible()
  await expect(openAndClose(page)).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Turn all off' })).toHaveCount(0)
})

test('Games has no way to switch the whole floor, even signed in', async ({ page }) => {
  await page.goto('/app/games')
  await signIn(page)
  await expect(page.getByRole('list', { name: 'Games' }).getByRole('listitem')).toHaveCount(31)
  await expect(openAndClose(page)).toHaveCount(0)
  await expect(page.getByRole('button', { name: 'Turn all off' })).toHaveCount(0)
})

test('turning all off asks first, says what it will skip, and can be cancelled', async ({ page, browser }) => {
  test.setTimeout(120_000)
  await page.goto('/app/')
  await signIn(page)
  const section = openAndClose(page)
  await expect(section.getByRole('button', { name: 'Turn all on' })).toBeVisible()
  await expectNoAxeViolations(page)

  // Asking changes nothing.
  await section.getByRole('button', { name: 'Turn all off' }).click()
  const ask = page.getByRole('alertdialog', { name: 'Turn all games off?' })
  await expect(ask).toContainText(/\d+ games?, one at a time, oldest first/)
  await expectNoAxeViolations(page)
  await ask.getByRole('button', { name: 'Cancel' }).click()
  await expect(ask).toHaveCount(0)
  await expect(section.getByRole('button', { name: 'Turn all off' })).toBeVisible()

  // Tapped as someone scrolling down would: just above the bottom bar.
  const turnAllOff = section.getByRole('button', { name: 'Turn all off' })
  await turnAllOff.evaluate((button) => {
    const bar = document.querySelector('nav')?.getBoundingClientRect().height ?? 0
    window.scrollBy(0, button.getBoundingClientRect().bottom - (window.innerHeight - bar))
  })
  await turnAllOff.click()
  await page.getByRole('alertdialog').getByRole('button', { name: 'Turn all off' }).click()
  // The progress replaces the buttons, with Stop in view without scrolling.
  await expect(section).toContainText(/Turning off · \d+ of \d+/)
  // Not under the bottom bar either, once the (smooth) scroll has settled.
  const stop = section.getByRole('button', { name: 'Stop' })
  const bar = page.getByRole('navigation', { name: 'Main' })
  await expect
    .poll(async () => {
      const [stopBox, barBox] = await Promise.all([stop.boundingBox(), bar.boundingBox()])
      return stopBox && barBox ? barBox.y - (stopBox.y + stopBox.height) : -1
    })
    .toBeGreaterThanOrEqual(0)
  await expect(stop).toBeInViewport({ ratio: 1 })
  await expect(section).toContainText('started by you')
  await expect(section.getByRole('button', { name: 'Turn all off' })).toHaveCount(0)
  await expectNoAxeViolations(page)

  // Another device, signed in, sees the run go.
  const elsewhere = await browser.newContext({ ...PHONE_CONTEXT, baseURL: test.info().project.use.baseURL })
  const other = await elsewhere.newPage()
  await other.goto('/app/')
  await signIn(other)
  await expect(openAndClose(other)).toContainText(/Turning off · \d+ of \d+/)

  await section.getByRole('button', { name: 'Stop' }).click()
  // It stays, saying how far it got, until dismissed.
  await expect(section).toContainText(/Stopped after \d+ of \d+/, { timeout: 15_000 })
  await expectNoAxeViolations(page)
  // Only here: the other device is back to the buttons, with no summary.
  await expect(openAndClose(other).getByRole('button', { name: 'Turn all off' })).toBeVisible()
  await expect(openAndClose(other)).not.toContainText('Stopped after')
  await elsewhere.close()
  // And a reload keeps it.
  await page.reload()
  await expect(section).toContainText(/Stopped after \d+ of \d+/)
  await section.getByRole('button', { name: 'Dismiss' }).click()
  await expect(section).not.toContainText('Stopped after')
  await expect(section.getByRole('button', { name: 'Turn all off' })).toBeVisible()
})

test('turning all on runs to the end and leaves a summary', async ({ page }) => {
  test.setTimeout(120_000)
  await page.goto('/app/')
  await signIn(page)
  const section = openAndClose(page)
  await section.getByRole('button', { name: 'Turn all on' }).click()
  const ask = page.getByRole('alertdialog', { name: 'Turn all games on?' })
  await expect(ask).toContainText(/Turns on \d+/)
  await ask.getByRole('button', { name: 'Turn all on' }).click()

  // Its progress is the all-off test's to check: with only what that one
  // stopped left to switch, this run can end before a look could catch it.
  await expect(section).toContainText(/Turned on \d+/, { timeout: 90_000 })
  await expectNoAxeViolations(page)
  await section.getByRole('button', { name: 'Dismiss' }).click()
  await expect(section.getByRole('button', { name: 'Turn all on' })).toBeVisible()
})
