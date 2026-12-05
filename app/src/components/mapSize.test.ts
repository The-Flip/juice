import { describe, expect, it } from 'vitest'
import type { FloorMap } from '@/api/schema'
import { mapSize } from './mapSize'

const LAYOUT: FloorMap = {
  columns: 2,
  rows: 2,
  places: [{ asset_id: 'M0013', column: 1, row: 1, name: 'Blackout', short_name: null }],
  version: 'v1',
  unplaced: [],
}

describe('the map’s size', () => {
  // Chrome on a phone or tablet slides its address bar away as the page scrolls,
  // and back at the top and the end: rows sized from what is showing (dvh)
  // grew and shrank with it, and the page jumped.
  it('sizes its rows from the screen with the browser’s bar showing, so they hold still as it slides away', () => {
    const row = String(mapSize(LAYOUT)['--game-row' as keyof ReturnType<typeof mapSize>])
    expect(row).toContain('100svh')
    expect(row).not.toContain('dvh')
  })
})
