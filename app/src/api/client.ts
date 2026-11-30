// The one way the app reads /api/v2. Errors keep the server's `code`
// (api_v2.md §2): branch on it, never on the message.

export class ApiError extends Error {
  readonly status: number
  readonly code: string

  constructor(status: number, code: string, message: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
  }
}

export async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(path, { headers: { accept: 'application/json' } })
  if (!response.ok) throw await apiError(response)
  return (await response.json()) as T
}

async function apiError(response: Response): Promise<ApiError> {
  try {
    const body = (await response.json()) as { error?: { code?: string; message?: string } }
    if (body.error?.code) {
      return new ApiError(response.status, body.error.code, body.error.message ?? body.error.code)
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
