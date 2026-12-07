import { expect, test, type APIRequestContext, type Page } from '@playwright/test'
import type { FloorMap, StripList } from '../src/api/schema.ts'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Moving, freeing and filling outlets from a strip's page
// (docs/app-v2/outlet_assignment.md, step 7). The fixture has the museum's
// strips (tests/e2e/seed.py, STRIPS): Coin-Op/Neon has Pokémon (Premium) on
// outlet 1 and outlets 5 and 6 open, and other strips have open outlets of
// their own. History of Pinball is unreachable (`--with-problems`).
// `--interactive` takes a label as a strip would, and juice applies it on
// the strip's ok.
//
// These write the labels every other screen reads, so they run after the
// rest (playwright.config.ts), one at a time, and put back what they change.
test.describe.configure({ mode: 'serial' })

// The fixture's strips, in the order of their device ids.
const STRIPS = [
  'Coin-Op/Neon',
  'Art row',
  'History of Pinball',
  'Fireball/Aztec row',
  'tile wall row',
  'Godzilla Row (Right)',
  'double row, front half',
  'double row, back half',
  'Godzilla Row (Left)',
  'Workshop',
  'Back office',
]
const strip = (name: string) => `E2ESTRIP${String(STRIPS.indexOf(name)).padStart(2, '0')}${'0'.repeat(24)}`
const stripPage = (name: string) => `/outlets/${strip(name)}`

function outlets(page: Page) {
  return page.getByRole('list', { name: 'Outlets' })
}

async function plugOf(request: APIRequestContext, row: string, outlet: number): Promise<number> {
  const read = await request.get('/api/v2/strips')
  expect(read.ok()).toBe(true)
  const { strips } = (await read.json()) as StripList
  const found = strips.find((each) => each.device_id === strip(row))?.outlets.find((each) => each.outlet === outlet)
  if (!found) throw new Error(`the fixture has no outlet ${outlet} on ${row}`)
  return found.plug_id
}

/** An outlet's Kasa label as juice holds it, to put back after a test writes another. */
async function labelOf(request: APIRequestContext, row: string, outlet: number): Promise<string> {
  // A context of its own, signed in: the strips are for operators, and the
  // page's own sign-in is part of the test.
  await request.get('/login')
  const read = await request.get('/api/v2/strips')
  expect(read.ok()).toBe(true)
  const { strips } = (await read.json()) as StripList
  const found = strips.find((each) => each.device_id === strip(row))?.outlets.find((each) => each.outlet === outlet)
  if (!found) throw new Error(`the fixture has no outlet ${outlet} on ${row}`)
  return found.alias
}

async function readMap(request: APIRequestContext): Promise<FloorMap> {
  const read = await request.get('/api/v2/floor-map')
  expect(read.ok()).toBe(true)
  return (await read.json()) as FloorMap
}

/** Puts a game back on an outlet through the API, waiting for the labels to be written. */
async function putBack(page: Page, row: string, outlet: number, assetId: string) {
  const plug = await plugOf(page.request, row, outlet)
  const answer = await page.request.put(`/api/v2/outlets/${plug}/game`, { data: { asset_id: assetId } })
  if (!answer.ok()) console.warn(`could not put ${assetId} back on ${row}, outlet ${outlet}: HTTP ${answer.status()}`)
  await expect
    .poll(async () => (await (await page.request.get('/api/v2/strips')).json() as StripList).strips
      .find((each) => each.device_id === strip(row))?.outlets.find((each) => each.outlet === outlet)?.machine?.asset_id)
    .toBe(assetId)
}

type Answer = Awaited<ReturnType<APIRequestContext['get']>>
type StripOutlet = StripList['strips'][number]['outlets'][number]

/** An answer's error code, or null when it went through; never throws, for the cleanups. */
async function errorCode(answer: Answer): Promise<string | null> {
  if (answer.ok()) return null
  const body = (await answer.json().catch(() => null)) as { error?: { code?: string } } | null
  return body?.error?.code ?? `HTTP ${answer.status()}`
}

/**
 * A cleanup's loop: once no change is running (`probe` is refused while any
 * is, goes through when none is, and only asks), reads the outlet and, until it is `settled`, writes
 * again. Warns rather than throws, so a test's own failure is the one shown.
 */
async function settleOutlet(
  request: APIRequestContext,
  row: string,
  outlet: number,
  what: string,
  steps: { probe: (plug: number) => Promise<Answer>; settled: (outlet: StripOutlet | undefined) => boolean; write: (plug: number) => Promise<Answer> },
) {
  const wait = () => new Promise((resolve) => setTimeout(resolve, 500))
  const until = Date.now() + 30_000
  try {
    const plug = await plugOf(request, row, outlet)
    while (Date.now() < until) {
      // Only a probe that went through shows no change is running: any other refusal proves nothing.
      const probed = await errorCode(await steps.probe(plug))
      if (probed === 'relabel_in_flight') {
        await wait()
        continue
      }
      if (probed !== null) return console.warn(`could not ${what}: can't tell whether a change is running (${probed})`)
      const read = await request.get('/api/v2/strips')
      const strips = read.ok() ? ((await read.json()) as StripList).strips : null
      if (strips === null) {
        await wait()
        continue
      }
      if (steps.settled(strips.find((each) => each.device_id === strip(row))?.outlets.find((each) => each.outlet === outlet))) return
      const refused = await errorCode(await steps.write(plug))
      if (refused !== null && refused !== 'relabel_in_flight' && refused !== 'command_in_flight') return console.warn(`could not ${what}: ${refused}`)
      await wait()
    }
    console.warn(`could not ${what} in 30 s`)
  } catch (error) {
    console.warn(`could not ${what}: ${String(error)}`)
  }
}

/** Takes a game off an outlet through the API if it is there, and waits for the outlet to be free of it. */
async function takeOff(request: APIRequestContext, row: string, outlet: number, assetId: string) {
  await settleOutlet(request, row, outlet, `take ${assetId} off ${row}, outlet ${outlet}`, {
    // A put of it here is refused while any change runs, and otherwise writes nothing harmful: it is only asked.
    probe: (plug) => request.get(`/api/v2/outlets/${plug}/game/preview?asset_id=${assetId}`),
    settled: (there) => there?.machine?.asset_id !== assetId,
    write: (plug) => request.delete(`/api/v2/outlets/${plug}/game?asset_id=${assetId}`),
  })
}

test('an operator moves a game to an open outlet, and puts it back from there', async ({ page }) => {
  await page.goto(stripPage('Coin-Op/Neon'))
  await signIn(page)
  let moved = false
  try {
    await outlets(page).getByRole('button', { name: /^Outlet 1: Pokémon/ }).click()
    const sheet = page.getByRole('dialog')
    const here = sheet.getByRole('region', { name: 'This outlet' })
    // The seeded label, or the one juice wrote on an earlier try: a retry starts from either.
    await expect(here).toContainText(/Pokémon( \(Premium\))? - M0026/)
    await here.getByRole('button', { name: /^Move to another outlet/ }).click()

    // Every open outlet juice can reach, by strip: Coin-Op/Neon's own two first.
    // (History of Pinball, which it can't, has no open outlet to leave out.)
    await expect(sheet.getByRole('heading', { name: 'Move Pokémon (Premium) to…' })).toBeVisible()
    const choices = sheet.getByRole('region', { name: 'Open outlets' })
    await expectNoAxeViolations(page)
    await choices.getByRole('group', { name: 'Godzilla Row (Right)' }).getByRole('button', { name: /^Outlet 5/ }).click()

    // What it will write, before anything is sent.
    await expect(sheet.getByRole('heading', { name: 'Move Pokémon (Premium) to Godzilla Row (Right), outlet 5?' })).toBeVisible()
    const writes = sheet.getByRole('list', { name: 'Kasa labels' }).getByRole('listitem')
    await expect(writes).toHaveCount(2)
    await expect(writes.nth(0)).toContainText('Coin-Op/Neon, outlet 1')
    await expect(writes.nth(0)).toContainText(/Pokémon( \(Premium\))? - M0026/)
    await expect(writes.nth(0)).toContainText('Unused')
    await expect(writes.nth(1)).toContainText('Godzilla Row (Right), outlet 5')
    await expect(writes.nth(1)).toContainText('Pokémon - M0026')
    await expect(sheet).toContainText('Plug it into the new outlet as well')
    await expectNoAxeViolations(page)
    await sheet.getByRole('button', { name: 'Move', exact: true }).click()
    moved = true

    await expect(sheet.getByRole('status')).toHaveText('Moved Pokémon (Premium) to Godzilla Row (Right), outlet 5.')
    await expect(writes.nth(1)).toContainText('Done')
    await expectNoAxeViolations(page)
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 1: Open/ })).toBeVisible()

    // Back again, from the open outlet: choosing a game on an outlet moves it here.
    await outlets(page).getByRole('button', { name: /^Outlet 1: Open/ }).click()
    await sheet.getByRole('button', { name: 'Put a game on this outlet' }).click()
    await sheet.getByRole('searchbox', { name: 'Find a game' }).fill('pokemon')
    const onOne = sheet.getByRole('group', { name: /^On an outlet/ })
    await expect(onOne).toContainText('Godzilla Row (Right), outlet 5')
    await onOne.getByRole('button', { name: /^Pokémon \(Premium\)/ }).click()
    await expect(sheet.getByRole('heading', { name: 'Move Pokémon (Premium) to Coin-Op/Neon, outlet 1?' })).toBeVisible()
    await sheet.getByRole('button', { name: 'Move', exact: true }).click()
    await expect(sheet.getByRole('status')).toHaveText('Moved Pokémon (Premium) to Coin-Op/Neon, outlet 1.')
    moved = false
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 1: Pokémon/ })).toBeVisible()
  } finally {
    if (moved) await putBack(page, 'Coin-Op/Neon', 1, 'M0026')
  }
})

test('an operator puts a game that is on no outlet on one, and takes it off again, leaving the map', async ({ page, request }) => {
  const map = await readMap(page.request)
  const label = await labelOf(request, 'Art row', 2)
  await page.goto(stripPage('Art row'))
  await signIn(page)
  try {
    const sheet = page.getByRole('dialog')
    await outlets(page).getByRole('button', { name: /^Outlet 2: Open/ }).click()
    await sheet.getByRole('button', { name: 'Put a game on this outlet' }).click()
    await sheet.getByRole('searchbox', { name: 'Find a game' }).fill('sports')
    await sheet.getByRole('group', { name: 'On no outlet' }).getByRole('button', { name: /^The Sports Zone/ }).click()

    await expect(sheet.getByRole('heading', { name: 'Put The Sports Zone on Art row, outlet 2?' })).toBeVisible()
    await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('Sports Zone - M0025')
    await sheet.getByRole('button', { name: 'Put it here' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Put The Sports Zone on Art row, outlet 2.')
    await page.keyboard.press('Escape')

    await outlets(page).getByRole('button', { name: /^Outlet 2: The Sports Zone/ }).click()
    await sheet.getByRole('region', { name: 'This outlet' }).getByRole('button', { name: /^Take off the floor/ }).click()
    await expect(sheet.getByRole('heading', { name: 'Take The Sports Zone off the floor?' })).toBeVisible()
    await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('Unused')
    const offMap = sheet.getByRole('checkbox', { name: 'Also take The Sports Zone off the floor map' })
    await expect(offMap).toBeChecked()
    await offMap.uncheck()
    await sheet.getByRole('button', { name: 'Take off the floor', exact: true }).click()
    await expect(sheet.getByRole('status')).toHaveText('Took The Sports Zone off the floor.')
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 2: Open/ })).toBeVisible()
  } finally {
    // Off again if the test failed with it on: a retry looks for it on no outlet.
    await takeOff(page.request, 'Art row', 2, 'M0025')
    // Its own spare label ("Unused 9b - 2"), not the Unused taking it off wrote.
    await nameBack(page.request, 'Art row', 2, label)
  }
  // Left on the map, as asked.
  expect((await readMap(page.request)).version).toBe(map.version)
})

test('taking a game off the floor takes it off the floor map too, unless asked not to', async ({ page }) => {
  const before = await readMap(page.request)
  await page.goto(stripPage('Coin-Op/Neon'))
  await signIn(page)
  try {
    const sheet = page.getByRole('dialog')
    await outlets(page).getByRole('button', { name: /^Outlet 1: Pokémon/ }).click()
    await sheet.getByRole('region', { name: 'This outlet' }).getByRole('button', { name: /^Take off the floor/ }).click()
    await expect(sheet).toContainText('Unplug it when you move it')
    await sheet.getByRole('button', { name: 'Take off the floor', exact: true }).click()
    await expect(sheet.getByRole('status')).toHaveText('Took Pokémon (Premium) off the floor.')
    await expect(sheet).toContainText('Taken off the floor map.')
    const after = await readMap(page.request)
    expect(after.places.map((place) => place.asset_id)).not.toContain('M0026')
    expect(after.unplaced.map((game) => game.asset_id)).toContain('M0026')
  } finally {
    await putBack(page, 'Coin-Op/Neon', 1, 'M0026')
    const now = await readMap(page.request)
    const restored = await page.request.put('/api/v2/floor-map', {
      data: { version: now.version, places: before.places.map(({ asset_id, column, row }) => ({ asset_id, column, row })) },
    })
    if (!restored.ok()) console.warn(`could not put the floor map back: HTTP ${restored.status()}`)
  }
})

test('a long name is shortened in its label, and the confirmation says so', async ({ page }) => {
  await page.goto(stripPage('double row, front half'))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  await outlets(page).getByRole('button', { name: /^Outlet 2: Dr\. Dude and His Excellent Ray/ }).click()
  await sheet.getByRole('button', { name: /^Move to another outlet/ }).click()
  await sheet.getByRole('group', { name: 'Godzilla Row (Right)' }).getByRole('button', { name: /^Outlet 6/ }).click()
  await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('Dr. Dude and His - M0050')
  await expect(sheet).toContainText('shortened')
  // Nothing sent.
  await sheet.getByRole('button', { name: 'Cancel' }).click()
  await expect(sheet.getByRole('region', { name: 'This outlet' })).toBeVisible()
})

test('a game on a strip juice can’t reach can’t be moved or taken off', async ({ page }) => {
  await page.goto(stripPage('History of Pinball'))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  await outlets(page).getByRole('button', { name: /^Outlet 1:/ }).click()
  const here = sheet.getByRole('region', { name: 'This outlet' })
  await expect(here.getByRole('button', { name: /^Move to another outlet/ })).toBeDisabled()
  await expect(here.getByRole('button', { name: /^Take off the floor/ })).toBeDisabled()
  await expect(here).toContainText('juice can’t reach this strip')
})

test('an operator names an outlet with no game, marks it unused, and a name with an asset id is refused', async ({ page }) => {
  await page.goto(stripPage('tile wall row'))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  try {
    await outlets(page).getByRole('button', { name: /^Outlet 4: Open/ }).click()
    await sheet.getByRole('region', { name: 'This outlet' }).getByRole('button', { name: 'Name this outlet' }).click()
    // A spare's label ("Unused") means nothing: the field starts empty.
    const field = sheet.getByRole('textbox', { name: 'Name' })
    await expect(field).toHaveValue('')
    await field.fill('M0042 sign')
    await sheet.getByRole('button', { name: 'Next' }).click()
    await expect(sheet).toContainText('has an asset id in it')
    await expect(sheet.getByRole('button', { name: 'Name it' })).toHaveCount(0)

    // Back to the field, as typed, to fix it.
    await sheet.getByRole('button', { name: 'Cancel' }).click()
    await expect(sheet.getByRole('textbox', { name: 'Name' })).toHaveValue('M0042 sign')
    // Enter goes on, as Next does: not Back, the button before it.
    await sheet.getByRole('textbox', { name: 'Name' }).fill('East Neon')
    await sheet.getByRole('textbox', { name: 'Name' }).press('Enter')
    await expect(sheet.getByRole('heading', { name: 'Name tile wall row, outlet 4 “East Neon”?' })).toBeVisible()
    await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('East Neon')
    await expectNoAxeViolations(page)
    await sheet.getByRole('button', { name: 'Name it' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Named tile wall row, outlet 4 “East Neon”.')
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 4: Open/ })).toContainText('“East Neon”')

    // Empty marks it unused.
    await outlets(page).getByRole('button', { name: /^Outlet 4: Open/ }).click()
    await sheet.getByRole('button', { name: 'Name this outlet' }).click()
    await expect(sheet.getByRole('textbox', { name: 'Name' })).toHaveValue('East Neon')
    await sheet.getByRole('textbox', { name: 'Name' }).fill('')
    await sheet.getByRole('button', { name: 'Next' }).click()
    await sheet.getByRole('button', { name: 'Mark unused' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Marked tile wall row, outlet 4 unused.')
  } finally {
    // The fixture's own label back.
    await nameBack(page.request, 'tile wall row', 4, 'Unused')
  }
})

/** Names an outlet back through the API, and waits for its label to read so. */
async function nameBack(request: APIRequestContext, row: string, outlet: number, label: string) {
  await settleOutlet(request, row, outlet, `name ${row}, outlet ${outlet} back`, {
    // Another name here is refused while any change runs, and is only asked.
    probe: (plug) => request.get(`/api/v2/outlets/${plug}/label/preview?label=${encodeURIComponent(`${label} probe`)}`),
    settled: (there) => there?.alias === label,
    write: (plug) => request.put(`/api/v2/outlets/${plug}/label`, { data: { label } }),
  })
}

test('an operator plugs in a game juice doesn’t monitor, from its sheet on the hub', async ({ page, request }) => {
  const label = await labelOf(request, 'Coin-Op/Neon', 5)
  await page.goto('/')
  await signIn(page)
  try {
    await page.getByRole('list', { name: 'Floor map' }).getByRole('button', { name: /^The Sports Zone, not monitored/ }).click()
    await page.getByRole('dialog', { name: 'The Sports Zone' }).getByRole('link', { name: 'Plug in' }).click()

    await expect(page.getByRole('heading', { name: 'Plug in The Sports Zone' })).toBeVisible()
    await expect(page.getByText('Strips whose games stand nearest it come first.')).toBeVisible()
    await expectNoAxeViolations(page)
    const open = page.getByRole('region', { name: 'Open outlets' })
    await open.getByRole('group', { name: /^Coin-Op\/Neon/ }).getByRole('button', { name: /^Outlet 5/ }).click()
    const sheet = page.getByRole('dialog')
    await expect(sheet.getByRole('heading', { name: 'Put The Sports Zone on Coin-Op/Neon, outlet 5?' })).toBeVisible()
    await sheet.getByRole('button', { name: 'Put it here' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Put The Sports Zone on Coin-Op/Neon, outlet 5.')
    await page.keyboard.press('Escape')
    await expect(page.getByRole('link', { name: 'Coin-Op/Neon, outlet 5' })).toBeVisible()
    await expect(open).toHaveCount(0)
  } finally {
    await takeOff(page.request, 'Coin-Op/Neon', 5, 'M0025')
    await nameBack(page.request, 'Coin-Op/Neon', 5, label)
  }
})

test('replacing a game on the floor map puts the new one on the old one’s outlet, and replacing it back puts that back', async ({ page }) => {
  const before = await readMap(page.request)
  const editor = page.getByRole('list', { name: 'Floor map editor' })
  const onPokemonsOutlet = async () =>
    ((await (await page.request.get('/api/v2/strips')).json()) as StripList).strips
      .find((each) => each.device_id === strip('Coin-Op/Neon'))?.outlets.find((each) => each.outlet === 1)?.machine?.asset_id

  async function replace(old: RegExp, title: string, assetId: string, outlet: string, change: string, chosen: boolean) {
    await editor.getByRole('button', { name: old }).click()
    await page.getByRole('button', { name: 'Replace…' }).click()
    const picker = page.getByRole('dialog', { name: title })
    await picker.getByRole('searchbox', { name: 'Find a game' }).fill(assetId)
    await picker.getByRole('button', { name: new RegExp(assetId) }).click()
    await page.getByRole('button', { name: 'Review' }).click()
    const review = page.getByRole('dialog', { name: /^Save \d changes?\?$/ })
    // Chosen for a game new to the map; offered to one already on it, which may only have been pushed there.
    if (chosen) await expect(review.getByRole('radio', { name: outlet })).toBeChecked()
    else await review.getByRole('radio', { name: outlet }).check()
    await review.getByRole('button', { name: 'Save' }).click()
    const saved = page.getByRole('dialog', { name: 'Saved' })
    await expect(saved.getByRole('list', { name: 'Outlet changes' })).toContainText(change)
    await expect(saved.getByRole('status')).toHaveText('Outlet changed.', { timeout: 20_000 })
    return saved
  }

  await page.goto('/floor-map/edit')
  await signIn(page)
  try {
    const saved = await replace(/^Pokémon \(Premium\), /, 'Replace Pokémon (Premium) with…', 'M0025', 'Pokémon (Premium)’s outlet, Coin-Op/Neon, outlet 1', 'Coin-Op/Neon, outlet 1: Pokémon (Premium) → The Sports Zone', false)
    await expectNoAxeViolations(page)
    await saved.getByRole('button', { name: 'Done' }).click()
    expect(await onPokemonsOutlet()).toBe('M0025')

    // And back: Pokémon, off the map and on no outlet now, takes The Sports Zone's.
    await replace(/^The Sports Zone, /, 'Replace The Sports Zone with…', 'M0026', 'The Sports Zone’s outlet, Coin-Op/Neon, outlet 1', 'Coin-Op/Neon, outlet 1: The Sports Zone → Pokémon (Premium)', true)
    expect(await onPokemonsOutlet()).toBe('M0026')
  } finally {
    if ((await onPokemonsOutlet()) !== 'M0026') await putBack(page, 'Coin-Op/Neon', 1, 'M0026')
    const now = await readMap(page.request)
    const same = JSON.stringify(now.places.map(({ asset_id, column, row }) => [asset_id, column, row]).sort()) === JSON.stringify(before.places.map(({ asset_id, column, row }) => [asset_id, column, row]).sort())
    if (!same) {
      const restored = await page.request.put('/api/v2/floor-map', {
        data: { version: now.version, places: before.places.map(({ asset_id, column, row }) => ({ asset_id, column, row })) },
      })
      if (!restored.ok()) console.warn(`could not put the floor map back: HTTP ${restored.status()}`)
    }
  }
})
