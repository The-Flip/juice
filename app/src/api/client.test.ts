import { describe, expect, it } from 'vitest'
import { ApiError, describeLoadError } from './client'

describe('describeLoadError', () => {
  it('says juice cannot be reached only when fetch itself failed', () => {
    expect(describeLoadError(new TypeError('Failed to fetch'))).toMatch(/can.t reach juice/i)
  })

  it('passes on the server’s own message', () => {
    expect(describeLoadError(new ApiError(500, 'internal', 'database is locked'))).toMatch(/database is locked/)
  })

  it('does not blame the connection for anything else', () => {
    const text = describeLoadError(new SyntaxError('Unexpected token < in JSON'))
    expect(text).not.toMatch(/can.t reach/i)
    expect(text).toMatch(/something went wrong/i)
  })
})
