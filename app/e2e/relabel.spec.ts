import { expect, test, type APIRequestContext, type Page } from '@playwright/test'
import type { FloorMap, StripList } from '../src/api/schema.ts'
import { expectNoAxeViolations, signIn } from './fixtures.ts'

// Moving, freeing and filling outlets from a strip's page
// (docs/app-v2/outlet_assignment.md, step 7). The fixture's games fill its
// strips in order from Row 1, so Row 5 has Pokemon (Premium) on outlet 4 and
// outlets 5 and 6 open, and Rows 6 to 8 have no game. Row 2 is unreachable
// (`--with-problems`). `--interactive` takes a label as a strip would, and
// juice applies it on the strip's ok.
//
// These write the labels every other screen reads, so they run after the
// rest (playwright.config.ts), one at a time, and put back what they change.
test.describe.configure({ mode: 'serial' })

const strip = (n: number) => `E2ESTRIP0${n - 1}${'0'.repeat(24)}`
const stripPage = (n: number) => `/app/outlets/${strip(n)}`

function outlets(page: Page) {
  return page.getByRole('list', { name: 'Outlets' })
}

async function plugOf(request: APIRequestContext, row: number, outlet: number): Promise<number> {
  const read = await request.get('/api/v2/strips')
  expect(read.ok()).toBe(true)
  const { strips } = (await read.json()) as StripList
  const found = strips.find((each) => each.device_id === strip(row))?.outlets.find((each) => each.outlet === outlet)
  if (!found) throw new Error(`the fixture has no outlet ${outlet} on Row ${row}`)
  return found.plug_id
}

async function readMap(request: APIRequestContext): Promise<FloorMap> {
  const read = await request.get('/api/v2/floor-map')
  expect(read.ok()).toBe(true)
  return (await read.json()) as FloorMap
}

/** Puts a game back on an outlet through the API, waiting for the labels to be written. */
async function putBack(page: Page, row: number, outlet: number, assetId: string) {
  const plug = await plugOf(page.request, row, outlet)
  const answer = await page.request.put(`/api/v2/outlets/${plug}/game`, { data: { asset_id: assetId } })
  if (!answer.ok()) console.warn(`could not put ${assetId} back on Row ${row}, outlet ${outlet}: HTTP ${answer.status()}`)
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
  row: number,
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
async function takeOff(request: APIRequestContext, row: number, outlet: number, assetId: string) {
  await settleOutlet(request, row, outlet, `take ${assetId} off Row ${row}, outlet ${outlet}`, {
    // A put of it here is refused while any change runs, and otherwise writes nothing harmful: it is only asked.
    probe: (plug) => request.get(`/api/v2/outlets/${plug}/game/preview?asset_id=${assetId}`),
    settled: (there) => there?.machine?.asset_id !== assetId,
    write: (plug) => request.delete(`/api/v2/outlets/${plug}/game?asset_id=${assetId}`),
  })
}

test('an operator moves a game to an open outlet, and puts it back from there', async ({ page }) => {
  await page.goto(stripPage(5))
  await signIn(page)
  let moved = false
  try {
    await outlets(page).getByRole('button', { name: /^Outlet 4: Pokemon/ }).click()
    const sheet = page.getByRole('dialog')
    const here = sheet.getByRole('region', { name: 'This outlet' })
    // The seeded label, or the one juice wrote on an earlier try: a retry starts from either.
    await expect(here).toContainText(/Pokemon( \(Premium\))? - M0028/)
    await here.getByRole('button', { name: /^Move to another outlet/ }).click()

    // Every open outlet juice can reach, by strip: Row 5's own two, then Row 6's.
    await expect(sheet.getByRole('heading', { name: 'Move Pokemon (Premium) to…' })).toBeVisible()
    const choices = sheet.getByRole('region', { name: 'Open outlets' })
    await expect(choices.getByRole('group', { name: 'Row 2' })).toHaveCount(0)
    await expectNoAxeViolations(page)
    await choices.getByRole('group', { name: 'Row 6' }).getByRole('button', { name: /^Outlet 1/ }).click()

    // What it will write, before anything is sent.
    await expect(sheet.getByRole('heading', { name: 'Move Pokemon (Premium) to Row 6, outlet 1?' })).toBeVisible()
    const writes = sheet.getByRole('list', { name: 'Kasa labels' }).getByRole('listitem')
    await expect(writes).toHaveCount(2)
    await expect(writes.nth(0)).toContainText('Row 5, outlet 4')
    await expect(writes.nth(0)).toContainText(/Pokemon( \(Premium\))? - M0028/)
    await expect(writes.nth(0)).toContainText('Unused')
    await expect(writes.nth(1)).toContainText('Row 6, outlet 1')
    await expect(writes.nth(1)).toContainText('Pokemon - M0028')
    await expect(sheet).toContainText('Plug it into the new outlet as well')
    await expectNoAxeViolations(page)
    await sheet.getByRole('button', { name: 'Move', exact: true }).click()
    moved = true

    await expect(sheet.getByRole('status')).toHaveText('Moved Pokemon (Premium) to Row 6, outlet 1.')
    await expect(writes.nth(1)).toContainText('Done')
    await expectNoAxeViolations(page)
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 4: Open/ })).toBeVisible()

    // Back again, from the open outlet: choosing a game on an outlet moves it here.
    await outlets(page).getByRole('button', { name: /^Outlet 4: Open/ }).click()
    await sheet.getByRole('button', { name: 'Put a game on this outlet' }).click()
    await sheet.getByRole('searchbox', { name: 'Find a game' }).fill('pokemon')
    const onOne = sheet.getByRole('group', { name: /^On an outlet/ })
    await expect(onOne).toContainText('Row 6, outlet 1')
    await onOne.getByRole('button', { name: /^Pokemon \(Premium\)/ }).click()
    await expect(sheet.getByRole('heading', { name: 'Move Pokemon (Premium) to Row 5, outlet 4?' })).toBeVisible()
    await sheet.getByRole('button', { name: 'Move', exact: true }).click()
    await expect(sheet.getByRole('status')).toHaveText('Moved Pokemon (Premium) to Row 5, outlet 4.')
    moved = false
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 4: Pokemon/ })).toBeVisible()
  } finally {
    if (moved) await putBack(page, 5, 4, 'M0028')
  }
})

test('an operator puts a game that is on no outlet on one, and takes it off again, leaving the map', async ({ page }) => {
  const map = await readMap(page.request)
  await page.goto(stripPage(6))
  await signIn(page)
  try {
    const sheet = page.getByRole('dialog')
    await outlets(page).getByRole('button', { name: /^Outlet 2: Open/ }).click()
    await sheet.getByRole('button', { name: 'Put a game on this outlet' }).click()
    await sheet.getByRole('searchbox', { name: 'Find a game' }).fill('sports')
    await sheet.getByRole('group', { name: 'On no outlet' }).getByRole('button', { name: /^The Sports Zone/ }).click()

    await expect(sheet.getByRole('heading', { name: 'Put The Sports Zone on Row 6, outlet 2?' })).toBeVisible()
    await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('Sports Zone - M0101')
    await sheet.getByRole('button', { name: 'Put it here' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Put The Sports Zone on Row 6, outlet 2.')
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
    await takeOff(page.request, 6, 2, 'M0101')
  }
  // Left on the map, as asked.
  expect((await readMap(page.request)).version).toBe(map.version)
})

test('taking a game off the floor takes it off the floor map too, unless asked not to', async ({ page }) => {
  const before = await readMap(page.request)
  await page.goto(stripPage(5))
  await signIn(page)
  try {
    const sheet = page.getByRole('dialog')
    await outlets(page).getByRole('button', { name: /^Outlet 4: Pokemon/ }).click()
    await sheet.getByRole('region', { name: 'This outlet' }).getByRole('button', { name: /^Take off the floor/ }).click()
    await expect(sheet).toContainText('Unplug it when you move it')
    await sheet.getByRole('button', { name: 'Take off the floor', exact: true }).click()
    await expect(sheet.getByRole('status')).toHaveText('Took Pokemon (Premium) off the floor.')
    await expect(sheet).toContainText('Taken off the floor map.')
    const after = await readMap(page.request)
    expect(after.places.map((place) => place.asset_id)).not.toContain('M0028')
    expect(after.unplaced.map((game) => game.asset_id)).toContain('M0028')
  } finally {
    await putBack(page, 5, 4, 'M0028')
    const now = await readMap(page.request)
    const restored = await page.request.put('/api/v2/floor-map', {
      data: { version: now.version, places: before.places.map(({ asset_id, column, row }) => ({ asset_id, column, row })) },
    })
    if (!restored.ok()) console.warn(`could not put the floor map back: HTTP ${restored.status()}`)
  }
})

test('a long name is shortened in its label, and the confirmation says so', async ({ page }) => {
  await page.goto(stripPage(3))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  await outlets(page).getByRole('button', { name: /^Outlet 2: Tales of the Arabian Nights/ }).click()
  await sheet.getByRole('button', { name: /^Move to another outlet/ }).click()
  await sheet.getByRole('group', { name: 'Row 7' }).getByRole('button', { name: /^Outlet 1/ }).click()
  await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('Tales of the Arabian - M0014')
  await expect(sheet).toContainText('shortened')
  // Nothing sent.
  await sheet.getByRole('button', { name: 'Cancel' }).click()
  await expect(sheet.getByRole('region', { name: 'This outlet' })).toBeVisible()
})

test('a game on a strip juice can’t reach can’t be moved or taken off', async ({ page }) => {
  await page.goto(stripPage(2))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  await outlets(page).getByRole('button', { name: /^Outlet 1:/ }).click()
  const here = sheet.getByRole('region', { name: 'This outlet' })
  await expect(here.getByRole('button', { name: /^Move to another outlet/ })).toBeDisabled()
  await expect(here.getByRole('button', { name: /^Take off the floor/ })).toBeDisabled()
  await expect(here).toContainText('juice can’t reach this strip')
})

test('an operator names an outlet with no game, marks it unused, and a name with an asset id is refused', async ({ page }) => {
  await page.goto(stripPage(6))
  await signIn(page)
  const sheet = page.getByRole('dialog')
  try {
    await outlets(page).getByRole('button', { name: /^Outlet 3: Open/ }).click()
    await sheet.getByRole('region', { name: 'This outlet' }).getByRole('button', { name: 'Name this outlet' }).click()
    // The fixture's spare label means nothing: the field starts empty.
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
    await expect(sheet.getByRole('heading', { name: 'Name Row 6, outlet 3 “East Neon”?' })).toBeVisible()
    await expect(sheet.getByRole('list', { name: 'Kasa labels' })).toContainText('East Neon')
    await expectNoAxeViolations(page)
    await sheet.getByRole('button', { name: 'Name it' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Named Row 6, outlet 3 “East Neon”.')
    await page.keyboard.press('Escape')
    await expect(outlets(page).getByRole('button', { name: /^Outlet 3: Open/ })).toContainText('“East Neon”')

    // Empty marks it unused.
    await outlets(page).getByRole('button', { name: /^Outlet 3: Open/ }).click()
    await sheet.getByRole('button', { name: 'Name this outlet' }).click()
    await expect(sheet.getByRole('textbox', { name: 'Name' })).toHaveValue('East Neon')
    await sheet.getByRole('textbox', { name: 'Name' }).fill('')
    await sheet.getByRole('button', { name: 'Next' }).click()
    await sheet.getByRole('button', { name: 'Mark unused' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Marked Row 6, outlet 3 unused.')
  } finally {
    // The fixture's own label back.
    await nameBack(page.request, 6, 3, 'Outlet 6-3')
  }
})

/** Names an outlet back through the API, and waits for its label to read so. */
async function nameBack(request: APIRequestContext, row: number, outlet: number, label: string) {
  await settleOutlet(request, row, outlet, `name Row ${row}, outlet ${outlet} back`, {
    // Another name here is refused while any change runs, and is only asked.
    probe: (plug) => request.get(`/api/v2/outlets/${plug}/label/preview?label=${encodeURIComponent(`${label} probe`)}`),
    settled: (there) => there?.alias === label,
    write: (plug) => request.put(`/api/v2/outlets/${plug}/label`, { data: { label } }),
  })
}

test('an operator plugs in a game juice doesn’t monitor, from its sheet on the hub', async ({ page }) => {
  await page.goto('/app/')
  await signIn(page)
  try {
    await page.getByRole('list', { name: 'Floor map' }).getByRole('button', { name: /^The Sports Zone, not monitored/ }).click()
    await page.getByRole('dialog', { name: 'The Sports Zone' }).getByRole('link', { name: 'Plug in' }).click()

    await expect(page.getByRole('heading', { name: 'Plug in The Sports Zone' })).toBeVisible()
    await expect(page.getByText('Strips whose games stand nearest it come first.')).toBeVisible()
    await expectNoAxeViolations(page)
    const open = page.getByRole('region', { name: 'Open outlets' })
    await open.getByRole('group', { name: /^Row 6/ }).getByRole('button', { name: /^Outlet 2/ }).click()
    const sheet = page.getByRole('dialog')
    await expect(sheet.getByRole('heading', { name: 'Put The Sports Zone on Row 6, outlet 2?' })).toBeVisible()
    await sheet.getByRole('button', { name: 'Put it here' }).click()
    await expect(sheet.getByRole('status')).toHaveText('Put The Sports Zone on Row 6, outlet 2.')
    await page.keyboard.press('Escape')
    await expect(page.getByRole('link', { name: 'Row 6, outlet 2' })).toBeVisible()
    await expect(open).toHaveCount(0)
  } finally {
    await takeOff(page.request, 6, 2, 'M0101')
  }
})

test('replacing a game on the floor map puts the new one on the old one’s outlet, and replacing it back puts that back', async ({ page }) => {
  const before = await readMap(page.request)
  const editor = page.getByRole('list', { name: 'Floor map editor' })
  const onRow5Outlet4 = async () =>
    ((await (await page.request.get('/api/v2/strips')).json()) as StripList).strips
      .find((each) => each.device_id === strip(5))?.outlets.find((each) => each.outlet === 4)?.machine?.asset_id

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

  await page.goto('/app/floor-map/edit')
  await signIn(page)
  try {
    const saved = await replace(/^Pokemon \(Premium\), /, 'Replace Pokemon (Premium) with…', 'M0101', 'Pokemon (Premium)’s outlet, Row 5, outlet 4', 'Row 5, outlet 4: Pokemon (Premium) → The Sports Zone', false)
    await expectNoAxeViolations(page)
    await saved.getByRole('button', { name: 'Done' }).click()
    expect(await onRow5Outlet4()).toBe('M0101')

    // And back: Pokemon, off the map and on no outlet now, takes The Sports Zone's.
    await replace(/^The Sports Zone, /, 'Replace The Sports Zone with…', 'M0028', 'The Sports Zone’s outlet, Row 5, outlet 4', 'Row 5, outlet 4: The Sports Zone → Pokemon (Premium)', true)
    expect(await onRow5Outlet4()).toBe('M0028')
  } finally {
    if ((await onRow5Outlet4()) !== 'M0028') await putBack(page, 5, 4, 'M0028')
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
