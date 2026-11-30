import AxeBuilder from '@axe-core/playwright'
import { expect, type Page } from '@playwright/test'

/** Fails the test if axe finds any accessibility violation on the page. */
export async function expectNoAxeViolations(page: Page) {
  const results = await new AxeBuilder({ page }).analyze()
  expect(results.violations.map((v) => `${v.id}: ${v.help}`)).toEqual([])
}

/** Signs in through the server's own /login (dev auth: one click). */
export async function signIn(page: Page) {
  // The page's own header: the states gallery has more headers inside <main>.
  const header = page.getByRole('banner')
  await header.getByRole('link', { name: 'Sign in' }).click()
  await expect(header.getByRole('button', { name: /^Settings/ })).toBeVisible()
}

/** Signs out from the gear menu: Sign out is its last item. */
export async function signOut(page: Page) {
  await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).click()
  const items = page.getByRole('menuitem')
  await expect(items.last()).toHaveText('Sign out')
  await items.last().click()
}

/** The bottom navigation bar. */
export function navBar(page: Page) {
  return page.getByRole('navigation', { name: 'Main' })
}
