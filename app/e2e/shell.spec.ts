// Step 1: the hub's frame. Header, sign-in state, the bottom navigation bar and the
// session-ended banner (docs/app-v2/information_architecture.md §3, item 1).
import { expect, test } from '@playwright/test'
import { expectNoAxeViolations, navBar, signIn, signOut } from './fixtures.ts'

test('a visitor sees the hub, Home in the bottom bar and Sign in, with no banner', async ({ page }) => {
  await page.goto('/')
  const home = navBar(page).getByRole('link', { name: 'Home' })
  await expect(home).toBeVisible()
  await expect(home).toHaveAttribute('aria-current', 'page')
  // Along the bottom of the screen, within thumb reach: once the page has
  // settled, since the hub's list and map arrive after the bar.
  await expect(async () => {
    const box = await navBar(page).boundingBox()
    expect(box && box.y + box.height).toBe(page.viewportSize()?.height)
  }).toPass()
  await expect(page.getByRole('heading', { level: 1, name: 'Home' })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Sign in' })).toBeVisible()
  await expect(page.getByText('Your session ended')).toHaveCount(0)
  await expectNoAxeViolations(page)
})

test('signing in returns to the app, signed in; signing out returns as a visitor', async ({ page }) => {
  await page.goto('/')
  await signIn(page)
  await expect(page).toHaveURL(/:\d+\/$/)
  await page.getByRole('button', { name: /^Settings/ }).click()
  await expect(page.getByRole('menu').getByText('Developer')).toBeVisible()
  await expectNoAxeViolations(page)
  await page.keyboard.press('Escape')
  await expect(page.getByRole('menu')).toHaveCount(0)

  await signOut(page)
  await expect(page.getByRole('link', { name: 'Sign in' })).toBeVisible()
  await expect(page).toHaveURL(/:\d+\/$/)
  await expect(page.getByText('Your session ended')).toHaveCount(0)
})

test('a session that ended is loud, and Sign in again comes back to the same screen', async ({ page, context }) => {
  await page.goto('/')
  await signIn(page)

  // The session cookie goes away (expired, or the server forgot it) while this
  // browser still remembers having been signed in.
  await context.clearCookies()
  await page.goto('/nowhere-in-particular')

  await expect(page.getByText('Your session ended')).toBeVisible()
  await expectNoAxeViolations(page)
  await page.getByRole('link', { name: 'Sign in again' }).click()

  await expect(page.getByRole('button', { name: /^Settings/ })).toBeVisible()
  await expect(page).toHaveURL(/\/nowhere-in-particular$/)
  await expect(page.getByText('Your session ended')).toHaveCount(0)
})

test('an unknown page says so and offers the way home', async ({ page }) => {
  await page.goto('/no-such-screen')
  await expect(page.getByRole('heading', { name: 'No such page' })).toBeVisible()
  await navBar(page).getByRole('link', { name: 'Home' }).click()
  await expect(page).toHaveURL(/:\d+\/$/)
  await expect(page.getByRole('heading', { level: 1, name: 'Home' })).toBeVisible()
  await expectNoAxeViolations(page)
})

// The app took juice's root; v1 still has usage, air and the event log, so
// the settings menu keeps a way there for those signed in, and v1 a way back.
// A visitor isn't offered it.
test('signed in, the old version is in the settings menu, and comes back to the app', async ({ page }) => {
  await page.goto('/')
  // Once the session has loaded (Sign in shows), not before, when no sign-in control is drawn at all.
  await expect(page.getByRole('link', { name: 'Sign in' })).toBeVisible()
  await expect(page.getByRole('link', { name: 'Old Juice version' })).toHaveCount(0)

  await signIn(page)
  await page.getByRole('button', { name: /^Settings/ }).click()
  await page.getByRole('menuitem', { name: 'Old Juice version' }).click()
  await expect(page).toHaveURL(/\/old\/$/)
  await expect(page.getByRole('link', { name: 'Usage' })).toBeVisible()
  await page.getByRole('link', { name: 'New app' }).click()
  await expect(page).toHaveURL(/:\d+\/$/)
  await expect(page.getByRole('heading', { level: 1, name: 'Home' })).toBeVisible()
})
