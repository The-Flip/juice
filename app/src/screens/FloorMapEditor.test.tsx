import { act, screen, within } from '@testing-library/react'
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
  // Every read of the map, and how many saves had been sent by then.
  const mapReads: number[] = []
  stubServer(
    vi.fn<typeof fetch>(async (input, init) => {
      const url = String(input)
      if (url === '/api/v2/me') return json(typeof me === 'function' ? me() : me)
      if (url === '/api/v2/floor-map' && init?.method === 'PUT') {
        saves.push(JSON.parse(String(init.body)))
        return (saved ?? (() => json(MAP)))(init)
      }
      if (url === '/api/v2/floor-map') {
        mapReads.push(saves.length)
        return reads(init)
      }
      throw new Error(`unexpected fetch: ${url}`)
    }),
  )
  return { saves, mapReads }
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
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  sessionStorage.clear()
  localStorage.clear()
})

async function save() {
  await userEvent.click(screen.getByRole('button', { name: 'Review' }))
  await userEvent.click(within(await screen.findByRole('dialog', { name: /^Save \d+ changes?\?$/ })).getByRole('button', { name: 'Save' }))
}

/** The sheet a save that took leaves open, saying so, closed by Done. */
async function closeSaved() {
  const saved = within(await screen.findByRole('dialog', { name: 'Saved' }))
  expect(saved.getByText(/^Saved\./)).toBeInTheDocument()
  await userEvent.click(saved.getByRole('button', { name: 'Done' }))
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
    // This tab keeps drafts, so nothing warns that it won't.
    expect(screen.queryByText(/won’t keep these changes/)).not.toBeInTheDocument()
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
    // A server that, once it has taken the save, is read as holding it.
    const { saves } = serve(operator, { map: () => () => json(saves.length ? after : MAP), saved: () => json(after) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await userEvent.click(tile(/^Blackout, A1$/))
    await userEvent.click(screen.getByRole('button', { name: 'Take off map' }))

    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    const review = await screen.findByRole('dialog', { name: 'Save 1 change?' })
    expect(within(review).getAllByRole('listitem').map((item) => item.textContent)).toEqual(['BlackoutA1 → off the map'])
    await userEvent.click(within(review).getByRole('button', { name: 'Save' }))

    await closeSaved()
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
      JSON.stringify({
        actor: 'dana@example.org',
        base: { ...MAP, version: 'v0' },
        placed: { M0013: { column: 1, row: 1 }, M0011: { column: 3, row: 1 } },
      }),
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
    await closeSaved()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('says a save juice didn’t answer in time may still land, when the map doesn’t show it yet, and calls it saved when it does', async () => {
    let landed = false
    const after: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 1, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    const { mapReads } = serve(operator, {
      map: () => () => json(landed ? after : MAP),
      saved: () => Promise.reject(new DOMException('timed out', 'TimeoutError')),
    })
    const { client } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'juice didn’t answer in time, and the map doesn’t show the changes yet. They may still be saved; if not, save again.',
    )
    // The map was read again after the save went out.
    expect(mapReads.at(-1)).toBe(1)
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()

    // It lands, and the stream has the map read again: the save was this person's, not someone else's.
    landed = true
    await act(() => client.invalidateQueries({ queryKey: ['floor-map'] }))
    expect(await screen.findByText(/^Saved\./)).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
  })

  it('forgets a draft left without saving, rather than bring it back next time', async () => {
    serve(operator)
    const { router } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(within(screen.getByRole('navigation', { name: 'Main' })).getByRole('link', { name: 'Home' }))
    await userEvent.click(within(await screen.findByRole('alertdialog', { name: 'Leave without saving?' })).getByRole('button', { name: 'Leave' }))
    await act(() => router.navigate('/floor-map/edit'))
    await screen.findByRole('list', { name: 'Floor map editor' })
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(sessionStorage.getItem('juice.floorMapDraft')).toBeNull()
  })

  it('ends the draft when every change is undone, so someone else’s save is no conflict', async () => {
    serve(operator)
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(screen.getByRole('button', { name: 'Undo' }))
    expect(sessionStorage.getItem('juice.floorMapDraft')).toBeNull()
  })

  it('raises no conflict for a kept draft with nothing left to save', async () => {
    const { mapReads } = serve(operator)
    sessionStorage.setItem(
      'juice.floorMapDraft',
      // Kept as it began (every change undone), on a layout someone has since changed: Godzilla stood at C3.
      JSON.stringify({
        actor: 'dana@example.org',
        base: { ...MAP, version: 'v0', places: [MAP.places[0], { ...MAP.places[1], column: 3 }] },
        placed: { M0013: { column: 1, row: 1 }, M0018: { column: 3, row: 3 } },
      }),
    )
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    // Nothing left to save, the kept draft is set aside; the editor waits for the map and follows it.
    await vi.waitFor(() => expect(mapReads).toHaveLength(1))
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)))
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    // And the editor follows the map as it is now, not the one the draft began from.
    expect(tile(/^Godzilla \(Premium\), B3$/)).toBeInTheDocument()
  })

  it('ends the draft when a game is moved back to where it was saved, and follows the map again', async () => {
    let moved = false
    serve(operator, { map: () => () => json(moved ? { ...MAP, places: [MAP.places[0], { ...MAP.places[1], column: 3 }], version: 'v2' } : MAP) })
    const { client } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await userEvent.click(within(editor()).getByRole('button', { name: 'Empty spot C2' }))
    await userEvent.click(within(await screen.findByRole('dialog', { name: 'Put a game at C2' })).getByRole('button', { name: /Blackout/ }))
    await userEvent.click(within(editor()).getByRole('button', { name: 'Empty spot A1' }))
    await userEvent.click(within(await screen.findByRole('dialog', { name: 'Put a game at A1' })).getByRole('button', { name: /Blackout/ }))
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
    expect(sessionStorage.getItem('juice.floorMapDraft')).toBeNull()

    // Someone saves Godzilla to C3: the editor shows it there, with nothing to say about a conflict.
    moved = true
    await act(() => client.invalidateQueries({ queryKey: ['floor-map'] }))
    expect(await screen.findByRole('button', { name: /^Godzilla \(Premium\), C3$/ })).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('reads the map after a save refused as someone else’s, and calls it saved if the layout is this draft', async () => {
    // An earlier try juice took after giving up on its answer; this one is refused as stale.
    let landed = false
    const after: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 1, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    serve(operator, {
      map: () => () => json(landed ? after : MAP),
      saved: () => {
        landed = true
        return json({ error: { code: 'layout_changed', message: 'someone saved the floor map since this was read', detail: { version: 'v2' } } }, 409)
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    expect(await screen.findByText(/^Saved\./)).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('keeps a restored draft’s changes when a move made after it is undone', async () => {
    serve(operator)
    sessionStorage.setItem(
      'juice.floorMapDraft',
      JSON.stringify({ actor: 'dana@example.org', base: MAP, placed: { M0013: { column: 1, row: 1 }, M0018: { column: 2, row: 3 }, M0011: { column: 3, row: 1 } } }),
    )
    renderAt('/floor-map/edit')
    expect(await screen.findByRole('button', { name: /^The Incredible Hulk, C1, changed$/ })).toBeInTheDocument()
    await userEvent.click(tile(/^Blackout, A1$/))
    await userEvent.click(screen.getByRole('button', { name: 'Take off map' }))
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('2 changes, not saved')
    await userEvent.click(screen.getByRole('button', { name: 'Undo' }))
    expect(tile(/^The Incredible Hulk, C1, changed$/)).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('1 change, not saved')
  })

  it('lets the page go without the browser’s warning when the session ended, since the draft is kept for after', async () => {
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
    const leaving = () => {
      const event = new Event('beforeunload', { cancelable: true })
      window.dispatchEvent(event)
      return event.defaultPrevented
    }
    expect(leaving()).toBe(true)
    await save()
    await screen.findByRole('link', { name: 'Sign in again' })
    expect(leaving()).toBe(false)
  })

  it('won’t put a game on a spot someone else’s save filled while the list was open', async () => {
    let filled = false
    const taken: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 2, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    serve(operator, { map: () => () => json(filled ? taken : MAP) })
    const { client } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await userEvent.click(within(editor()).getByRole('button', { name: 'Empty spot C2' }))
    const picker = await screen.findByRole('dialog', { name: 'Put a game at C2' })
    // Meanwhile, someone else puts Hulk there.
    filled = true
    await act(() => client.invalidateQueries({ queryKey: ['floor-map'] }))
    await userEvent.click(within(picker).getByRole('button', { name: /Blackout/ }))
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('C2 is taken now, by The Incredible Hulk.')
    expect(tile(/^Blackout, A1$/)).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Draft' })).toHaveTextContent('No changes')
  })

  it('says so when this browser won’t keep the draft through a reload, and still warns before leaving', async () => {
    let signedIn = true
    serve(() => (signedIn ? operator : visitor), {
      saved: () => {
        signedIn = false
        return json({ error: { code: 'unauthenticated', message: 'login required' } }, 401)
      },
    })
    // This tab's storage only: the app still remembers being signed in, which is what makes the session "ended".
    vi.stubGlobal('sessionStorage', {
      getItem: () => null,
      removeItem: () => undefined,
      setItem: () => {
        throw new DOMException('blocked', 'SecurityError')
      },
    })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    expect(screen.getByText('This browser won’t keep these changes if the page reloads. Save them before signing in again or leaving.')).toBeInTheDocument()
    await save()
    await screen.findByRole('link', { name: 'Sign in again' })
    const event = new Event('beforeunload', { cancelable: true })
    window.dispatchEvent(event)
    expect(event.defaultPrevented).toBe(true)
  })

  it('keeps the newer map when a save answers after someone else’s save was read', async () => {
    let answer!: () => void
    let theirs = false
    const ours: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 1, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    const later: FloorMap = { ...ours, places: [MAP.places[0]!, { ...MAP.places[1]!, column: 3, row: 3 }, ours.places[2]!], version: 'v3' }
    serve(operator, {
      map: () => () => json(theirs ? later : MAP),
      saved: () => new Promise((resolve) => (answer = () => resolve(json(ours)))),
    })
    const { client } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    // Saved, then someone else saved after it, and the stream had the map read: v3.
    theirs = true
    await act(() => client.invalidateQueries({ queryKey: ['floor-map'] }))
    await act(async () => answer())
    await closeSaved()
    expect(await screen.findByRole('button', { name: /^Godzilla \(Premium\), C3$/ })).toBeInTheDocument()
    expect(client.getQueryData<FloorMap>(['floor-map'])?.version).toBe('v3')
  })

  it('holds the review open, and the map still, until the save answers', async () => {
    let answer!: () => void
    serve(operator, { saved: () => new Promise((resolve) => (answer = () => resolve(json(MAP)))) })
    renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await userEvent.click(screen.getByRole('button', { name: 'Review' }))
    const review = await screen.findByRole('dialog', { name: 'Save 1 change?' })
    await userEvent.click(within(review).getByRole('button', { name: 'Save' }))
    expect(within(review).getByRole('button', { name: 'Keep editing' })).toBeDisabled()
    await userEvent.keyboard('{Escape}')
    expect(screen.getByRole('dialog', { name: 'Save 1 change?' })).toBeInTheDocument()
    await act(async () => answer())
    // Then the same sheet says it saved, until Done.
    expect(await screen.findByRole('dialog', { name: 'Saved' })).toBeInTheDocument()
    expect(screen.queryByRole('dialog', { name: 'Save 1 change?' })).not.toBeInTheDocument()
  })

  it('ends on the map the server holds when the layout is put back while a save’s answer is on its way', async () => {
    // A, saved as B by this person, then put back to A by someone else before B's answer arrives.
    let answer!: () => void
    const b: FloorMap = { ...MAP, places: [...MAP.places, { asset_id: 'M0011', column: 3, row: 1, name: 'The Incredible Hulk', short_name: 'Hulk' }], version: 'v2', unplaced: [] }
    serve(operator, { saved: () => new Promise((resolve) => (answer = () => resolve(json(b)))) })
    const { client } = renderAt('/floor-map/edit')
    await screen.findByRole('list', { name: 'Floor map editor' })
    await putHulkAt('C1')
    await save()
    // The stream had the map read meanwhile: A again, the very version the draft began from.
    await act(() => client.invalidateQueries({ queryKey: ['floor-map'] }))
    await act(async () => answer())
    await closeSaved()
    await vi.waitFor(() => expect(client.getQueryData<FloorMap>(['floor-map'])?.places).toHaveLength(2))
    expect(within(editor()).queryByRole('button', { name: /Hulk/ })).not.toBeInTheDocument()
  })
})
