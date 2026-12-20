import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { createElement } from 'react'
import { afterEach, vi } from 'vitest'
import { useFloor } from '@/floor/store'

afterEach(() => {
  // Unmounting stops the live stream; then forget what it said.
  // Storage first: reset reads back what this device kept.
  cleanup()
  localStorage.clear()
  useFloor.getState().reset()
})

// Every browser has it; jsdom doesn't. A test that cares spies on it.
Element.prototype.scrollIntoView = () => {}

// The power graph draws with ECharts on a canvas, and jsdom has neither the
// canvas nor ResizeObserver it needs. It is tested in src/domain/power.test.ts
// and e2e/power.spec.ts; in a screen's tests it stands in as the region it is.
vi.mock('@/components/LazyPowerGraph', () => ({
  LazyPowerGraph: () => createElement('section', { 'aria-label': 'Power' }),
  LazyStripPowerGraph: () => createElement('section', { 'aria-label': 'Power' }),
}))
