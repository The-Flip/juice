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
