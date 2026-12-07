// The app calls them games: the word people at the museum use. The server and
// its API still say machine (`/api/v2/machines`), so the word may reach a
// screen only inside a message the server wrote, quoted as it sent it.
import { expect, test, type Page } from '@playwright/test'
import { signIn } from './fixtures.ts'

// The server's own words, shown as it sent them: the reason in an audit-log
// entry (the states gallery has one of each).
const THE_SERVERS = [/machine is shutdown-locked/g, /machine was locked during reboot/g]

// A game's own name, as FlipFix has it: the museum calls Duck Locker a claw machine.
const GAME_NAMES = [/Claw Machine/g]

/** Everything on the page a person can read or a screen reader can say. */
async function wordsOn(page: Page): Promise<string> {
  const words = await page.evaluate(() => {
    const said = ['aria-label', 'aria-description', 'title', 'placeholder', 'alt']
    const attributes = [...document.querySelectorAll('*')].flatMap((element) =>
      said.map((name) => element.getAttribute(name)).filter((value) => value !== null),
    )
    return [document.title, document.body.innerText, ...attributes].join('\n')
  })
  return [...THE_SERVERS, ...GAME_NAMES].reduce((text, quoted) => text.replace(quoted, ''), words)
}

async function expectNoMachines(page: Page, what: string) {
  const lines = (await wordsOn(page)).split('\n').filter((line) => /machine/i.test(line))
  expect(lines, what).toEqual([])
}

test('no screen says machine, signed in or not', async ({ page, context }) => {
  const SCREENS = ['/', '/?game=M0021', '/?game=M0025', '/games', '/games?q=xyzzy', '/m/M0021', '/m/M0016', '/m/NOPE', '/outlets', `/outlets/E2ESTRIP06${'0'.repeat(24)}`, '/outlets/NOPE', '/no-such-screen', '/_states']
  const visit = async (path: string) => {
    await page.goto(path)
    // Settled: the page's own heading is up, and nothing is still loading
    // (but in the states gallery, which shows loading as one of its states).
    await expect(page.getByRole('heading', { level: 1 }).first()).toBeVisible()
    if (!path.endsWith('_states')) await expect(page.getByText(/Loading/)).toHaveCount(0)
  }
  for (const path of SCREENS) {
    await visit(path)
    await expectNoMachines(page, `${path}, a visitor`)
  }
  await signIn(page)
  for (const path of SCREENS) {
    await visit(path)
    await expectNoMachines(page, `${path}, signed in`)
  }
  // The settings menu.
  await page.getByRole('banner').getByRole('button', { name: /^Settings/ }).click()
  await page.getByRole('menu', { name: /^Settings/ }).waitFor()
  await expectNoMachines(page, 'the settings menu')
  await page.keyboard.press('Escape')
  // The questions before turning everything on or off.
  await page.goto('/')
  for (const button of ['Turn all on', 'Turn all off']) {
    await page.getByRole('button', { name: button }).click()
    const ask = page.getByRole('alertdialog')
    // Settled once the server's preview is in: what it would turn on or off.
    // Not "one at a time": with every game already on, it turns on only outlets, or nothing.
    await expect(ask).toContainText(/Turns (on|off) |Nothing to turn/)
    await expectNoMachines(page, `the ${button} question`)
    await ask.getByRole('button', { name: 'Cancel' }).click()
    await expect(ask).toHaveCount(0)
  }
  // A session that ended, with its banner.
  await context.clearCookies()
  await page.goto('/games')
  await page.getByRole('link', { name: 'Sign in again' }).first().waitFor()
  await expectNoMachines(page, 'a session that ended')
})

test('an old /machines address lands on Games, with its search and sort, and Back gets past it', async ({ page }) => {
  await page.goto('/')
  await expect(page.getByRole('heading', { level: 1, name: 'Home' })).toBeVisible()
  await page.goto('/machines?q=star&sort=year')
  await expect(page).toHaveURL(/\/games\?q=star&sort=year$/)
  await expect(page.getByRole('heading', { level: 1, name: 'Games' })).toBeVisible()
  // The old address took no place in history of its own: Back leaves Games.
  await page.goBack()
  await expect(page).toHaveURL(/:\d+\/$/)
})
