// How a name fits a floor map tile, measured in the map's own font: shared by
// the hub's map and the floor map editor, so a name looks the same on both.
import { useEffect, useMemo, useState, type RefObject } from 'react'
import { textSizes, type TextSize } from '@/domain/floorMap'
import { GAP } from '@/components/mapSize'

// The tile's padding and border on each side, and the gap between tiles, in
// px. Every tile has the border, transparent on juice's, so all have the same room.
const TILE_PADDING = 2
const TILE_BORDER = 1
// What CSS clips a tile's text to on one, two or three lines, should the
// browser wrap a word differently than measured. A name wraps onto as many
// lines as its row has room for, up to as many as there are here.
export const CLIP = ['truncate', 'line-clamp-2', 'line-clamp-3'] as const
const MOST_LINES = CLIP.length
// A name too long for its tile at the map's own size may take smaller text
// down to this: whole in 10 px reads better than "Cent…ede" in 12. Below it
// a name is shortened in the middle instead.
const SMALLEST_TEXT = 10

/** The map's own text size: set on a tile, or on the map for its tiles to take. */
export const TILE_TEXT = 'text-[clamp(0.75rem,min(3cqw,calc((var(--game-row)-6px)/2.2)),1.125rem)]'

/** A size a tile's text may be, in px: the map's own first, then smaller ones, down to SMALLEST_TEXT. */
interface TileTextSize extends TextSize {
  px: number
}
export type TileRoom = readonly [TileTextSize, ...TileTextSize[]]

/**
 * The sizes a tile's text may be, and the room each leaves, measured in the
 * map's own font: again whenever the map changes size, and once the web font
 * has loaded, since text measured in the fallback font is narrower. Null where
 * nothing can be measured (a test's DOM): names are then clipped at the end
 * by CSS instead.
 */
export function useTileRoom(list: RefObject<HTMLUListElement | null>, columns: number): TileRoom | null {
  // A tile's room in px, and the map's own text: its size, line height as a share of it, and font.
  const [room, setRoom] = useState<{ width: number; height: number; size: number; leading: number; weight: string; family: string } | null>(null)

  useEffect(() => {
    const element = list.current
    if (!element || typeof ResizeObserver === 'undefined') return
    let gone = false
    const measure = () => {
      if (gone) return
      const css = getComputedStyle(element)
      // clientWidth is inside the walls but takes in the floor's edge.
      const inside = element.clientWidth - parseFloat(css.paddingLeft) - parseFloat(css.paddingRight)
      const width = (inside - GAP * (columns - 1)) / columns - 2 * (TILE_PADDING + TILE_BORDER)
      // The tile sets its own font, from the map's width. A button on the
      // hub and in the editor; on Outlets, whatever is marked a tile.
      const tile = element.querySelector<HTMLElement>('button, [data-tile]')
      const text = tile ? getComputedStyle(tile) : css
      // clientHeight is inside the border already.
      const height = tile?.clientHeight ?? 0
      const size = parseFloat(text.fontSize)
      setRoom({ width, height, size, leading: parseFloat(text.lineHeight) / size, weight: text.fontWeight, family: text.fontFamily })
    }
    const observer = new ResizeObserver(measure)
    observer.observe(element)
    document.fonts?.ready.then(measure, (error: unknown) => console.warn('juice: web font did not load', error))
    return () => {
      gone = true
      observer.disconnect()
    }
  }, [list, columns])

  return useMemo(() => {
    if (!room) return null
    // Measured at each size, not scaled from one: the browser rounds a glyph's
    // width differently at each, enough to wrap or clip a name at its edge.
    const sizeAt = (px: number): TileTextSize | null => {
      const context = document.createElement('canvas').getContext('2d')
      if (!context) return null
      context.font = `${room.weight} ${px}px ${room.family}`
      // `normal` has no number in it: then one line, rather than none.
      const fit = Math.floor(room.height / (px * room.leading))
      const lines = Number.isFinite(fit) ? Math.min(MOST_LINES, Math.max(1, fit)) : 1
      return { px, lines, fitsOnALine: (text: string) => context.measureText(text).width <= room.width }
    }
    const [own, ...smaller] = textSizes(room.size, SMALLEST_TEXT).map(sizeAt)
    if (!own) return null
    return [own, ...smaller.filter((size) => size !== null)] as const
  }, [room])
}
