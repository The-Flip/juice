import '@testing-library/jest-dom/vitest'
import { cleanup } from '@testing-library/react'
import { afterEach } from 'vitest'
import { useFloor } from '@/floor/store'

afterEach(() => {
  // Unmounting stops the live stream; then forget what it said.
  cleanup()
  useFloor.getState().reset()
  localStorage.clear()
})
