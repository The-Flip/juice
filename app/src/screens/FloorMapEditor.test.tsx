import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { FloorMap } from '@/api/schema'
import { json, renderAt, stubServer } from '@/test-render'

const visitor = { audience: 'anonymous', capabilities: [] }
const viewer = { audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@example.org' }
const operator = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'dana@example.org' }

// A 3 × 3 room: Blackout at A1 and Godzilla at B3, with Hulk in FlipFix but not on the map.
const MAP: FloorMap = {
  columns: 3,
  rows: 3,
  places: [
    { asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null },
    { asset_id: 'M0018', column: 2, row: 3, name: 'Godzilla (Premium)', short_name: 'Godzilla' },
  ],
  version: 'v1',
  unplaced: [{ asset_id: 'M0011', name: 'The Incredible Hulk', short_name: 'Hulk' }],
}

type Answer = (init?: RequestInit) => Promise<Response> | Response

/** /me as given, the map, and the save's answer; records what each save sent. */
function serve(me: object | (() => object), { map = (): Answer => () => json(MAP), saved }: { map?: () => Answer; saved?: Answer } = {}) {
  const saves: unknown[] = []
  const reads = map()
  stubServer(
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(typeof me === 'function' ? me() : me)
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') {
        saves.push(JSON.parse(String(init.body)))
        return (saved ?? (() => json(MAP)))(init)
      }
      if (url === '/api/v2/floor-map') return reads(init)
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return { saves }
}

function editor() {
  return screen.getByRole('list', { name: 'Floor map editor' })
}

function tile(name: RegExp) {
  return within(editor()).getByRole('button', { name })
}

async function putHulkAt(spot: string) {
  await userEvent.click(within(editor()).getByRole('button', { name: `Empty spot ${spot}` }))
  const picker = await screen.findByRole('dialog', { name: `Put a game at ${spot}` })
  await userEvent.type(within(picker).getByRole('searchbox', { name: 'Find a game' }), 'hulk')
  await userEvent.click(within(picker).getByRole('button', { name: /Hulk/ }))
}

afterEach(() => {
  vi.unstubAllGlobals()
  sessionStorage.clear()
  localStorage.clear()
})

async function save() {
  await userEvent.click(screen.getByRole('button', { name: 'Review' }))
  await userEvent.click(within(await screen.findByRole('dialog', { name: /^Save \d+ changes?\?$/ })).getByRole('button', { name: 'Save' }))
}

describe('the floor map editor', () => {
  it('asks a visitor to sign in, and shows no editor', async () => {
    serve(visitor)
    renderAt('/floor-map/edit')
    expect(await screen.findByText('Sign in to edit the floor map.')).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'Edit floor map' })).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Floor map editor' })).not.toBeInTheDocument()
  })

  it('tells someone signed in without power control that they can’t edit it', async () => {
    serve(viewer)
    renderAt('/floor-map/edit')
    expect(await screen.findByText('Your account can’t change the floor map.')).toBeInTheDocument()
    expect(screen.queryByRole('list', { name: 'Floor map editor' })).not.toBeInTheDocument()
  })

  it('says it is loading the map, then shows every spot in the room', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    expect(await screen.findByText('Loading the floor map…')).toBeInTheDocument()
    expect(await screen.findByRole('list', { name: 'Floor map editor' })).toBeInTheDocument()
    expect(within(editor()).getAllByRole('listitem')).toHaveLength(9)
    expect(tile(/^Blackout, A1$/)).toBeInTheDocument()
    expect(tile(/^Godzilla \(Premium\), B3$/)).toHaveTextContent('Godzilla')
    expect(within(editor()).getByRole('button', { name: 'Empty spot C2' })).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(screen.getByRole('button', { name: 'Review' })).toBeDisabled()
  })

  it('says what went wrong when the map can’t be read', async () => {
    serve(operator, { map: () => () => json({ error: { code: 'boom', message: 'the store is down' } }, 500) })
    renderAt('/floor-map/edit')
    expect(await screen.findByRole('alert')).toHaveTextContent('the store is down')
  })

  it('puts any FlipFix game in an empty spot, and moves one already on the map there', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })

    await userEvent.click(within(editor()).getByRole('button', { name: 'Empty spot C2' }))
    const picker = await screen.findByRole('dialog', { name: 'Put a game at C2' })
    // Every game: those not on the map, and those on it, saying where.
    expect(within(picker).getByRole('button', { name: /Hulk/ })).toHaveTextContent('Not on the map')
    expect(within(picker).getByRole('button', { name: /Blackout/ })).toHaveTextContent('At A1')
    await userEvent.click(within(picker).getByRole('button', { name: /Blackout/ }))

    expect(tile(/^Blackout, C2, changed$/)).toBeInTheDocument()
    expect(within(editor()).getByRole('button', { name: 'Empty spot A1' })).toBeInTheDocument()
    await putHulkAt('A1')
    expect(tile(/^The Incredible Hulk, A1, changed$/)).toHaveTextContent('Hulk')
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('2 changes, not saved')
  })

  it('finds a game in the list by its asset tag too', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await userEvent.click(within(editor()).getByRole('button', { name: 'Empty spot C2' }))
    const picker = await screen.findByRole('dialog', { name: 'Put a game at C2' })
    await userEvent.type(within(picker).getByRole('searchbox', { name: 'Find a game' }), 'm0018')
    expect(within(picker).getAllByRole('button', { name: /Godzilla|Hulk|Blackout/ })).toHaveLength(1)
    await userEvent.clear(within(picker).getByRole('searchbox', { name: 'Find a game' }))
    await userEvent.type(within(picker).getByRole('searchbox', { name: 'Find a game' }), 'zzz')
    expect(within(picker).getByText('No FlipFix game matches.')).toBeInTheDocument()
  })

  it('takes a game off the map, and undoes and discards', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })

    await userEvent.click(tile(/^Blackout, A1$/))
    await userEvent.click(screen.getByRole('button', { name: 'Take off map' }))
    expect(within(editor()).queryByRole('button', { name: /^Blackout/ })).not.toBeInTheDocument()
    await putHulkAt('C3')
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('2 changes, not saved')

    await userEvent.click(screen.getByRole('button', { name: 'Undo' }))
    expect(within(editor()).queryByRole('button', { name: /Hulk/ })).not.toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('1 change, not saved')
    await userEvent.click(screen.getByRole('button', { name: 'Discard' }))
    expect(tile(/^Blackout, A1$/)).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(screen.getByRole('button', { name: 'Undo' })).toBeDisabled()
  })

  it('lists the changes before saving, and saves the whole layout with the version it was edited from', async () => {
    const after: FloorMap = {
      ...MAP,
      places: [{ asset_id: 'M0018', column: 2, row: 3, name: 'Godzilla (Premium)', short_name: 'Godzilla' }],
      version: 'v2',
      unplaced: [MAP.unplaced[0]!, { asset_id: 'M0013', name: 'Blackout', short_name: null }],
    }
    const { saves } = serve(operator, { saved: () => json(after) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await userEvent.click(tile(/^Blackout, A1$/))
    await userEvent.click(screen.getByRole('button', { name: 'Take off map' }))

    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    const review = await screen.findByRole('dialog', { name: 'Save 1 change?' })
    expect(within(review).getAllByRole('listitem').map((item) => item.textContent)).toEqual(['BlackoutA1 → off the map'])
    await userEvent.click(within(review).getByRole('button', { name: 'Save' }))

    expect(await screen.findByText(/^Saved\./)).toBeInTheDocument()
    expect(saves).toEqual([{ version: 'v1', places: [{ asset_id: 'M0018', column: 2, row: 3 }] }])
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(within(editor()).getByRole('button', { name: 'Empty spot A1' })).toBeInTheDocument()
  })

  it('keeps the draft when someone else saved first, and starts again from theirs when asked', async () => {
    let theirs = false
    const moved: FloorMap = {
      ...MAP,
      places: [
        { asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null },
        { asset_id: 'M0018', column: 3, row: 3, name: 'Godzilla (Premium)', short_name: 'Godzilla' },
      ],
      version: 'v2',
    }
    serve(operator, {
      map: () => () => json(theirs ? moved : MAP),
      saved: () => {
        theirs = true
        return json({ error: { code: 'layout_changed', message: 'someone saved the floor map since this was read', detail: { version: 'v2' } } }, 409)
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    await userEvent.click(within(await screen.findByRole('dialog', { name: 'Save 1 change?' })).getByRole('button', { name: 'Save' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('Someone saved the floor map since you started.')
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Start again from theirs' }))
    expect(await screen.findByRole('button', { name: /^Godzilla \(Premium\), C3$/ })).toBeInTheDocument()
    expect(within(editor()).queryByRole('button', { name: /Hulk/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('says to sign in again when the session ended before the save, and keeps the draft', async () => {
    serve(operator, { saved: () => json({ error: { code: 'unauthenticated', message: 'login required' } }, 401) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    await userEvent.click(within(await screen.findByRole('dialog', { name: 'Save 1 change?' })).getByRole('button', { name: 'Save' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Not saved: your session ended. Sign in again, then save.')
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()
  })

  it('says when juice couldn’t be reached, and keeps the draft to save again', async () => {
    serve(operator, { saved: () => Promise.reject(new TypeError('Failed to fetch')) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    await userEvent.click(within(await screen.findByRole('dialog', { name: 'Save 1 change?' })).getByRole('button', { name: 'Save' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Not saved: can’t reach juice. Check the connection, then save again.')
    expect(screen.getByRole('button', { name: 'Review' })).toBeEnabled()
  })

  it('keeps the editor and its draft when the session ends mid-edit, and shows the banner to sign in again', async () => {
    let signedIn = true
    serve(() => (signedIn ? operator : visitor), {
      saved: () => {
        signedIn = false
        return json({ error: { code: 'unauthenticated', message: 'login required' } }, 401)
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    expect(await screen.findByRole('link', { name: 'Sign in again' })).toBeInTheDocument()
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()
    expect(screen.queryByText('Sign in to edit the floor map.')).not.toBeInTheDocument()
  })

  it('keeps the draft through a reload, as signing in again is one', async () => {
    serve(operator)
    const first = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    first.unmount()

    renderAt('/floor-map/edit')
    expect(await screen.findByRole('button', { name: /^The Incredible Hulk, C1, changed$/ })).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('1 change, not saved')
    // Saved or discarded, it is gone.
    await userEvent.click(screen.getByRole('button', { name: 'Discard' }))
    expect(sessionStorage.length).toBe(0)
  })

  it('says at once when someone else has saved the map since the draft began, and offers no save over theirs', async () => {
    serve(operator)
    sessionStorage.setItem(
      'juice.floorMapDraft',
      JSON.stringify({ base: { ...MAP, version: 'v0' }, placed: { M0013: { column: 1, row: 1 }, M0011: { column: 3, row: 1 } } }),
    )
    renderAt('/floor-map/edit')
    expect(await screen.findByRole('alert')).toHaveTextContent('Someone saved the floor map since you started.')
    expect(screen.getByRole('button', { name: 'Review' })).toBeDisabled()
    await userEvent.click(screen.getByRole('button', { name: 'Start again from theirs' }))
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
  })

  it('reads the map after a save juice didn’t answer in time, and calls it saved if it was', async () => {
    let landed = false
    const after: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 1, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    serve(operator, {
      map: () => () => json(landed ? after : MAP),
      saved: () => {
        landed = true
        return Promise.reject(new DOMException('timed out', 'TimeoutError'))
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    expect(await screen.findByText(/^Saved\./)).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('says a save juice didn’t answer in time didn’t land, when the map shows it didn’t', async () => {
    serve(operator, { saved: () => Promise.reject(new DOMException('timed out', 'TimeoutError')) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    expect(await screen.findByRole('alert')).toHaveTextContent('Not saved: juice didn’t answer in time. Save again.')
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()
  })
})
