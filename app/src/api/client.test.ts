import { describe, expect, it } from 'vitest'
import { ApiError, describeLoadError, requestProblem } from './client'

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

describe('requestProblem', () => {
  it('sorts juice’s own answers: the session ended, not allowed, or answered with another error', () => {
    const ended = new ApiError(401, 'unauthenticated', 'sign in')
    const forbidden = new ApiError(403, 'forbidden', 'no')
    const locked = new ApiError(409, 'machine_locked', 'M0021 is shutdown-locked')
    expect(requestProblem(ended)).toEqual({ kind: 'session_ended', error: ended })
    expect(requestProblem(forbidden)).toEqual({ kind: 'not_allowed', error: forbidden })
    expect(requestProblem(locked)).toEqual({ kind: 'answered', error: locked })
  })

  it('tells no answer in time from no answer at all', () => {
    expect(requestProblem(new DOMException('timed out', 'TimeoutError'))).toEqual({ kind: 'no_answer' })
    expect(requestProblem(new TypeError('Failed to fetch'))).toEqual({ kind: 'unreachable' })
  })

  it('is unknown for anything else', () => {
    expect(requestProblem(new SyntaxError('Unexpected token < in JSON'))).toEqual({ kind: 'unknown' })
    expect(requestProblem(new DOMException('aborted', 'AbortError'))).toEqual({ kind: 'unknown' })
  })
})
