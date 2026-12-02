// The one way the app talks to /api/v2. Errors keep the server's `code`
// (api_v2.md §2): branch on it, never on the message.
import type { ErrorBody } from '@/api/schema'

export class ApiError extends Error {
  readonly status: number
  readonly code: string
  /** What makes the error actionable: who holds a conflicting command, say. */
  readonly detail: ErrorBody['error']['detail']

  constructor(status: number, code: string, message: string, detail?: ErrorBody['error']['detail']) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
    this.detail = detail
  }
}

export async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(path, { headers: { accept: 'application/json' } })
  if (!response.ok) throw await apiError(response)
  return (await response.json()) as T
}

// A power POST answers once the device call has started, which can take the
// server's whole retry budget (api_v2.md §6: 23.5 s). Past this, say so rather
// than leave the buttons greyed with nothing on screen.
const POST_TIMEOUT_MS = 30_000

/**
 * POSTs `body` as JSON; resolves with the response for the caller to read by
 * its status. Rejects with a DOMException named TimeoutError after 30 s.
 */
export async function postJson(path: string, body?: unknown): Promise<Response> {
  const response = await fetch(path, {
    method: 'POST',
    signal: AbortSignal.timeout(POST_TIMEOUT_MS),
    headers: { accept: 'application/json', 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  if (!response.ok) throw await apiError(response)
  return response
}

async function apiError(response: Response): Promise<ApiError> {
  try {
    // Not trusted to be an ErrorBody: a proxy can answer with anything.
    const body = (await response.json()) as Partial<ErrorBody> | null
    if (body?.error?.code) {
      return new ApiError(response.status, body.error.code, body.error.message ?? body.error.code, body.error.detail)
    }
  } catch {
    // Not a v2 error body (a proxy's HTML page, say): fall through to the status.
  }
  return new ApiError(response.status, 'http_error', `HTTP ${response.status}`)
}

/**
 * juice's own answer ("no such machine", "you can't do that"), as opposed to
 * a failure to get one. Asking again gets the same answer.
 */
export function isJuiceAnswer(error: unknown): boolean {
  return error instanceof ApiError && error.status < 500
}

/** What went wrong, for a person: what happened, and what to do. */
export function describeLoadError(error: unknown): string {
  if (error instanceof ApiError) {
    return `juice answered with an error: ${error.message}. Try again in a moment.`
  }
  // fetch rejects with a TypeError, and only that, when the request never got an answer.
  if (error instanceof TypeError) {
    return 'Can’t reach juice. Check the connection, then try again.'
  }
  return 'Something went wrong loading juice. Try again, and report it if it keeps happening.'
}
