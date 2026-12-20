import { expect, test, type Page } from '@playwright/test'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// A strip's power graph (docs/app-v2/power_graphs.md): its outlets stacked,
// their total on the right of the row beneath, and the page's outlet list
// following the moment the graph shows.

const STRIP = `/outlets/E2ESTRIP06${'0'.repeat(24)}`

function graph(page: Page) {
  return page.getByRole('region', { name: 'Power' })
}

test('a strip’s page opens on its outlets’ power now, with their total', async ({ page }) => {
  await page.goto(STRIP)
  await signIn(page)
  await expect(graph(page).getByRole('slider', { name: /power over time/ })).toBeVisible()
  await expect(graph(page).getByText('total', { exact: true })).toBeVisible()
  await expect(graph(page).getByText(/^\d+(\.\d+)? k?W$/)).toBeVisible()
  // No status bar or events on a strip: nothing asks for them.
  await expect(graph(page).getByRole('button', { name: /live/i })).toHaveAttribute('aria-pressed', 'true')
  await expectNoAxeViolations(page)
})

test('away from now, each outlet in the list says what it drew then', async ({ page }) => {
  await page.goto(STRIP)
  await signIn(page)
  const outlets = page.getByRole('list', { name: 'Outlets' })
  await expect(outlets.getByText(/then$/)).toHaveCount(0)
  await graph(page).getByRole('button', { name: 'More controls' }).click()
  await graph(page).getByRole('button', { name: 'Earlier' }).click()
  await expect(graph(page).getByText('average total', { exact: true })).toBeVisible()
  await expect(outlets.getByText(/then$/).first()).toBeVisible()
  await graph(page).getByRole('button', { name: /live/i }).click()
  await expect(outlets.getByText(/then$/)).toHaveCount(0)
})
