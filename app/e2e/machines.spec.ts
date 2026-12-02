import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// The seeded fixture has 31 machines. `--with-problems` (tests/e2e/serve.py,
// `inject_problem_states`) fixes three kinds of problem for the whole run: two
// machines drawing nothing (Blackout among them), one abandoned game (Comet),
// and one strip unreachable, which darkens six machines (The Addams Family
// among them). Every other status comes from the seeded readings and moves:
// a machine can be Attract, Playing, Powered or Off from one run to the next,
// so nothing here asserts one.

function machineList(page: Page) {
  return page.getByRole('list', { name: 'Machines' })
}

function row(page: Page, name: string) {
  return machineList(page).getByRole('listitem').filter({ has: page.getByText(name, { exact: true }) })
}

async function expectTheList(page: Page) {
  await expect(page.getByRole('heading', { level: 1, name: 'Machines' })).toBeVisible()
  await expect(page.getByText('31 machines')).toBeVisible()
  await expect(machineList(page).getByRole('listitem')).toHaveCount(31)

  // FlipFix's order: a leading "The", "A" or "An" is not sorted on.
  const rows = machineList(page).getByRole('listitem')
  await expect(rows.nth(0)).toContainText('The Addams Family')
  await expect(rows.nth(1)).toContainText('Asteroids (Arcade)')
  await expect(rows.nth(2)).toContainText('Attack From Mars')

  await expect(row(page, 'Blackout')).toContainText('No draw')
  await expect(row(page, 'Comet')).toContainText('Abandoned')
  await expect(row(page, 'The Addams Family')).toContainText('Unreachable')
}

test('a visitor reaches every machine, A–Z with its status, from the bar', async ({ page }) => {
  await page.goto('/app/')
  await navBar(page).getByRole('link', { name: 'Machines' }).click()
  await expect(page).toHaveURL(/\/app\/machines$/)
  await expect(navBar(page).getByRole('link', { name: 'Machines' })).toHaveAttribute('aria-current', 'page')
  await expect(navBar(page).getByRole('link', { name: 'Home' })).not.toHaveAttribute('aria-current', 'page')

  await expectTheList(page)
  await expectNoAxeViolations(page)
})

test('signed in, the list is the same', async ({ page }) => {
  await page.goto('/app/machines')
  await signIn(page)
  await expectTheList(page)
  await expectNoAxeViolations(page)
})

function searchField(page: Page) {
  return page.getByRole('searchbox', { name: 'Search machines' })
}

test('search narrows the list by name, and Enter opens the one match', async ({ page }) => {
  await page.goto('/app/machines')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(31)
  // On a phone the field waits for a tap: focused, its keyboard would cover the list.
  await expect(searchField(page)).not.toBeFocused()

  await searchField(page).fill('mars')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(2)
  await expect(page.getByText('2 of 31 machines')).toBeVisible()
  await expectNoAxeViolations(page)

  // Each word anywhere, in any order, live status kept.
  await searchField(page).fill('fam add')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(1)
  await expect(row(page, 'The Addams Family')).toContainText('Unreachable')
  await expect(page).toHaveURL(/\/app\/machines\?q=fam\+add$/)

  await searchField(page).press('Enter')
  await expect(page.getByRole('heading', { level: 1, name: 'The Addams Family' })).toBeVisible()
  const tag = new URL(page.url()).pathname.split('/').pop() ?? ''

  // Back returns to the same search.
  await page.goBack()
  await expect(searchField(page)).toHaveValue('fam add')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(1)

  // So does the page's own way up to Machines, from a row clicked at once.
  await searchField(page).fill('mars')
  await row(page, 'Revenge From Mars').click()
  await page.getByRole('main').getByRole('link', { name: 'Machines' }).click()
  await expect(searchField(page)).toHaveValue('mars')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(2)

  // Typed a letter at a time, slower than the address catches up: nothing typed is lost.
  await searchField(page).fill('')
  await searchField(page).pressSequentially('revenge', { delay: 350 })
  await expect(searchField(page)).toHaveValue('revenge')
  await expect(page).toHaveURL(/\?q=revenge$/)

  // Machines in the bar starts over.
  await navBar(page).getByRole('link', { name: 'Machines' }).click()
  await expect(searchField(page)).toHaveValue('')
  await expect(machineList(page).getByRole('listitem')).toHaveCount(31)

  // By asset tag, with or without its leading zeros.
  await searchField(page).fill(tag.replace(/^M0+/, 'm'))
  await expect(machineList(page).getByRole('listitem')).toHaveCount(1)
  await expect(row(page, 'The Addams Family')).toBeVisible()
})

test('a search with no match says so, and clears', async ({ page }) => {
  await page.goto('/app/machines?q=xyzzy')
  await expect(searchField(page)).toHaveValue('xyzzy')
  await expect(page.getByText('No machine matches “xyzzy”.')).toBeVisible()
  await expect(machineList(page)).toHaveCount(0)
  await expectNoAxeViolations(page)

  await page.getByRole('button', { name: 'Clear search' }).click()
  await expect(searchField(page)).toHaveValue('')
  await expect(searchField(page)).toBeFocused()
  await expect(machineList(page).getByRole('listitem')).toHaveCount(31)
  await expect(page).toHaveURL(/\/app\/machines$/)
})

test.describe('on a tablet', () => {
  test.use({ viewport: { width: 1024, height: 768 } })

  test('the search field is ready to type into', async ({ page }) => {
    await page.goto('/app/machines')
    await expect(searchField(page)).toBeFocused()
    await page.keyboard.type('godz')
    await expect(machineList(page).getByRole('listitem')).toHaveCount(1)
  })
})

// Status order for sorting (Unreachable first, Off last), by chip label.
const STATUS_RANK = ['Unreachable', 'Abandoned', 'No draw', 'Playing', 'Attract', 'Powered', 'Off']

async function chooseSort(page: Page, sort: string) {
  await page.getByRole('button', { name: /^Sort:/ }).click()
  await page.getByRole('menuitemradio', { name: sort }).click()
  await expect(page.getByRole('button', { name: `Sort: ${sort}` })).toBeVisible()
}

test('sorts by status or by year, and keeps the sort through a machine and back', async ({ page }) => {
  await page.goto('/app/machines')
  await expect(page.getByRole('button', { name: 'Sort: A–Z' })).toBeVisible()
  await expectNoAxeViolations(page)

  await chooseSort(page, 'Status')
  await expect(page).toHaveURL(/\/app\/machines\?sort=status$/)
  const rows = machineList(page).getByRole('listitem')
  await expect(rows.nth(0)).toContainText('Unreachable')
  const chips = await rows.evaluateAll((items) => items.map((item) => item.textContent ?? ''))
  const ranks = chips.map((text) => STATUS_RANK.findIndex((label) => text.endsWith(label)))
  expect(ranks).not.toContain(-1)
  expect(ranks).toEqual([...ranks].sort((a, b) => a - b))

  // Oldest first; a machine with no year last.
  await chooseSort(page, 'Year')
  await expect(page).toHaveURL(/\/app\/machines\?sort=year$/)
  await expect(rows.nth(0)).toContainText('Asteroids (Arcade)')
  await expect(rows.nth(1)).toHaveText(/^Black Knight/)
  await expect(rows.nth(2)).toHaveText(/^Blackout/)
  await expect(rows.last()).toContainText('Pokemon (Premium)')

  // With a search, the sort orders what matches.
  await page.getByRole('searchbox', { name: 'Search machines' }).fill('arcade')
  await expect(page).toHaveURL(/q=arcade/)
  await expect(page).toHaveURL(/sort=year/)
  await expect(rows).toHaveText([
    /^Asteroids \(Arcade\)/,
    /^Centipede \(Arcade\)/,
    /^Defender \(Arcade\)/,
    /^Galaga \(Arcade\)/,
    /^Tempest \(Arcade\)/,
    /^Ms\. Pac-Man \(Arcade\)/,
  ])

  // A machine and back, by the page's own link and by the browser.
  await rows.nth(0).getByRole('link').click()
  await page.getByRole('main').getByRole('link', { name: 'Machines' }).click()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()
  await expect(rows.nth(0)).toHaveText(/^Asteroids \(Arcade\)/)
  await rows.nth(1).getByRole('link').click()
  await page.goBack()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()
  await page.reload()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()

  // A–Z leaves the address as it was.
  await page.getByRole('searchbox', { name: 'Search machines' }).fill('')
  await chooseSort(page, 'A–Z')
  await expect(page).toHaveURL(/\/app\/machines$/)
  await expect(rows.nth(0)).toContainText('The Addams Family')
})
