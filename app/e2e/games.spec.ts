import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn } from './fixtures.ts'

// The seeded fixture has the museum's 34 games. `--with-problems`
// (tests/e2e/serve.py, `FIXTURE_PROBLEMS`) fixes three kinds of problem for
// the whole run: two games drawing nothing (Blackout among them), one
// abandoned game (Comet), and one strip unreachable, which darkens six games
// (The Getaway among them). Every other status comes from the seeded readings and moves:
// a game can be Attract, Playing, Powered or Off from one run to the next,
// so nothing here asserts one.

function gameList(page: Page) {
  return page.getByRole('list', { name: 'Games' })
}

function row(page: Page, name: string) {
  return gameList(page).getByRole('listitem').filter({ has: page.getByText(name, { exact: true }) })
}

async function expectTheList(page: Page) {
  await expect(page.getByRole('heading', { level: 1, name: 'Games' })).toBeVisible()
  await expect(page.getByText('34 games')).toBeVisible()
  await expect(gameList(page).getByRole('listitem')).toHaveCount(34)

  // FlipFix's order: a leading "The", "A" or "An" is not sorted on.
  const rows = gameList(page).getByRole('listitem')
  await expect(rows.nth(0)).toContainText('Add-A-Ball')
  await expect(rows.nth(1)).toContainText('The Addams Family (Coin Op)')
  await expect(rows.nth(2)).toContainText('Aztec (EM)')

  await expect(row(page, 'Blackout')).toContainText('No draw')
  await expect(row(page, 'Comet')).toContainText('Abandoned')
  await expect(row(page, 'The Getaway: High Speed II')).toContainText('Unreachable')
}

test('a visitor reaches every game, A–Z with its status, from the bar', async ({ page }) => {
  await page.goto('/')
  await navBar(page).getByRole('link', { name: 'Games' }).click()
  await expect(page).toHaveURL(/\/games$/)
  await expect(navBar(page).getByRole('link', { name: 'Games' })).toHaveAttribute('aria-current', 'page')
  await expect(navBar(page).getByRole('link', { name: 'Home' })).not.toHaveAttribute('aria-current', 'page')

  await expectTheList(page)
  await expectNoAxeViolations(page)
})

test('signed in, the list is the same', async ({ page }) => {
  await page.goto('/games')
  await signIn(page)
  await expectTheList(page)
  await expectNoAxeViolations(page)
})

function searchField(page: Page) {
  return page.getByRole('searchbox', { name: 'Search games' })
}

test('search narrows the list by name, and Enter opens the one match', async ({ page }) => {
  await page.goto('/games')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(34)
  // On a phone the field waits for a tap: focused, its keyboard would cover the list.
  await expect(searchField(page)).not.toBeFocused()

  await searchField(page).fill('star')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(2)
  await expect(page.getByText('2 of 34 games')).toBeVisible()
  await expectNoAxeViolations(page)

  // Each word anywhere, in any order, live status kept.
  await searchField(page).fill('speed get')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(1)
  await expect(row(page, 'The Getaway: High Speed II')).toContainText('Unreachable')
  await expect(page).toHaveURL(/\/games\?q=speed\+get$/)

  await searchField(page).press('Enter')
  await expect(page.getByRole('heading', { level: 1, name: 'The Getaway: High Speed II' })).toBeVisible()
  const tag = new URL(page.url()).pathname.split('/').pop() ?? ''

  // Back returns to the same search.
  await page.goBack()
  await expect(searchField(page)).toHaveValue('speed get')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(1)

  // So does the page's own way up to Games, from a row clicked at once.
  await searchField(page).fill('star')
  await row(page, 'Star Trek').click()
  await page.getByRole('main').getByRole('link', { name: 'Games' }).click()
  await expect(searchField(page)).toHaveValue('star')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(2)

  // Typed a letter at a time, slower than the address catches up: nothing typed is lost.
  await searchField(page).fill('')
  await searchField(page).pressSequentially('revenge', { delay: 350 })
  await expect(searchField(page)).toHaveValue('revenge')
  await expect(page).toHaveURL(/\?q=revenge$/)

  // Games in the bar starts over.
  await navBar(page).getByRole('link', { name: 'Games' }).click()
  await expect(searchField(page)).toHaveValue('')
  await expect(gameList(page).getByRole('listitem')).toHaveCount(34)

  // By asset tag, with or without its leading zeros.
  await searchField(page).fill(tag.replace(/^M0+/, 'm'))
  await expect(gameList(page).getByRole('listitem')).toHaveCount(1)
  await expect(row(page, 'The Getaway: High Speed II')).toBeVisible()
})

test('a search with no match says so, and clears', async ({ page }) => {
  await page.goto('/games?q=xyzzy')
  await expect(searchField(page)).toHaveValue('xyzzy')
  await expect(page.getByText('No game matches “xyzzy”.')).toBeVisible()
  await expect(gameList(page)).toHaveCount(0)
  await expectNoAxeViolations(page)

  await page.getByRole('button', { name: 'Clear search' }).click()
  await expect(searchField(page)).toHaveValue('')
  await expect(searchField(page)).toBeFocused()
  await expect(gameList(page).getByRole('listitem')).toHaveCount(34)
  await expect(page).toHaveURL(/\/games$/)
})

test.describe('on a tablet', () => {
  test.use({ viewport: { width: 1024, height: 768 } })

  test('the search field is ready to type into', async ({ page }) => {
    await page.goto('/games')
    await expect(searchField(page)).toBeFocused()
    await page.keyboard.type('godz')
    await expect(gameList(page).getByRole('listitem')).toHaveCount(1)
  })
})

// Status order for sorting (Unreachable first, Off last), by chip label.
const STATUS_RANK = ['Unreachable', 'Abandoned', 'No draw', 'Playing', 'Attract', 'Powered', 'Off']

async function chooseSort(page: Page, sort: string) {
  await page.getByRole('button', { name: /^Sort:/ }).click()
  await page.getByRole('menuitemradio', { name: sort }).click()
  await expect(page.getByRole('button', { name: `Sort: ${sort}` })).toBeVisible()
}

test('sorts by status or by year, and keeps the sort through a game and back', async ({ page }) => {
  await page.goto('/games')
  await expect(page.getByRole('button', { name: 'Sort: A–Z' })).toBeVisible()
  await expectNoAxeViolations(page)

  await chooseSort(page, 'Status')
  await expect(page).toHaveURL(/\/games\?sort=status$/)
  const rows = gameList(page).getByRole('listitem')
  await expect(rows.nth(0)).toContainText('Unreachable')
  const chips = await rows.evaluateAll((items) => items.map((item) => item.textContent ?? ''))
  const ranks = chips.map((text) => STATUS_RANK.findIndex((label) => text.endsWith(label)))
  expect(ranks).not.toContain(-1)
  expect(ranks).toEqual([...ranks].sort((a, b) => a - b))

  // Oldest first; a game with no year last.
  await chooseSort(page, 'Year')
  await expect(page).toHaveURL(/\/games\?sort=year$/)
  await expect(rows.nth(0)).toContainText('Lightning')
  await expect(rows.nth(1)).toContainText('Trade Winds')
  await expect(rows.last()).toContainText('Dr. Dude and His Excellent Ray')

  // With a search, the sort orders what matches, a year's games by name:
  // both 1979, and the server lists Star Trip first.
  await page.getByRole('searchbox', { name: 'Search games' }).fill('star')
  await expect(page).toHaveURL(/q=star/)
  await expect(page).toHaveURL(/sort=year/)
  await expect(rows).toHaveText([/^Star Trek/, /^Star Trip/])

  // A game and back, by the page's own link and by the browser.
  await rows.nth(0).getByRole('link').click()
  await page.getByRole('main').getByRole('link', { name: 'Games' }).click()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()
  await expect(rows.nth(0)).toHaveText(/^Star Trek/)
  await rows.nth(1).getByRole('link').click()
  await page.goBack()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()
  await page.reload()
  await expect(page.getByRole('button', { name: 'Sort: Year' })).toBeVisible()

  // A–Z leaves the address as it was.
  await page.getByRole('searchbox', { name: 'Search games' }).fill('')
  await chooseSort(page, 'A–Z')
  await expect(page).toHaveURL(/\/games$/)
  await expect(rows.nth(0)).toContainText('Add-A-Ball')
})
