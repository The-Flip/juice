// The floor map's size (docs/app-v2/floor_map.md, "The room"): how tall its
// rows are and how wide it may be, as CSS, for the map and for the page
// around it.
import type { CSSProperties } from 'react'
import type { FloorMap as Layout } from '@/api/schema'
import { rowSizes } from '@/domain/floorMap'

// Space the header (57 px), the navigation bar (57 px), the hub's own
// padding (16 px) and the room's walls and the floor's edge inside them
// (14 px at most) take, so the map on its own fits one screen. A row with a
// game gets an equal share of what's left after the gaps between rows, within
// limits: no smaller than a finger can still pick out on the smallest phone,
// no larger than a tile wants to be on a big screen. A row without one gets half.
// The screen is as it is with the browser's address bar showing (svh): Chrome
// slides that bar away and back as the page scrolls, and rows sized from what
// is showing (dvh) grew and shrank with it, jumping the page.
const CHROME = '144px'
const ROW_MIN = '30px'
const ROW_MAX = '4.5rem'
// The room is about twice as deep as it is wide. The map needn't be true to
// that, but it stays taller than it is wide: never wider than this share of
// its height, nor than MOST_ACROSS, which keeps a tile to about 10rem. Only
// on a screen bigger than a phone (`roomy:` in src/index.css).
const MOST_WIDTH = 0.9
const MOST_ACROSS = '60rem'
// The walls and the floor's edge inside them, top and bottom, at most.
const WALLS = '14px'
// The gap between tiles, in px.
export const GAP = 2

/**
 * How big the map is, as CSS variables: `--game-row`, a row with a game in
 * it, and `--map-width`, the most it may be across. On the map itself, and on
 * whatever lays the page out around it.
 */
export function mapSize(layout: Layout): CSSProperties {
  const units = rowSizes(layout).reduce((sum, size) => sum + (size === 'game' ? 1 : 0.5), 0)
  const gaps = `${GAP * (layout.rows - 1)}px`
  return {
    '--game-row': `clamp(${ROW_MIN}, calc((100svh - ${CHROME} - ${gaps}) / ${units}), ${ROW_MAX})`,
    '--map-width': `min(calc((${units} * var(--game-row) + ${gaps} + ${WALLS}) * ${MOST_WIDTH}), ${MOST_ACROSS})`,
  } as CSSProperties
}
