import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { afterEach } from 'vitest'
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
