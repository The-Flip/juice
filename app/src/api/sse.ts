// Server-sent events, read by hand rather than with EventSource, so the app
// sees the server's heartbeat comments: EventSource hides them, and without
// them a connection a proxy has silently killed looks merely quiet.

/**
 * Turns the stream's text, in whatever pieces it arrives, into the `data` of
 * each whole event. An event can be split across reads, and one read can carry
 * several (api_v2.md §5); nothing is parsed before its blank line arrives.
 */
export class SseParser {
  private buffer = ''

  push(chunk: string): string[] {
    this.buffer += chunk.replace(/\r\n/g, '\n')
    const events = this.buffer.split('\n\n')
    this.buffer = events.pop() ?? ''
    return events.flatMap((event) => {
      const data = event
        .split('\n')
        .filter((line) => line.startsWith('data:'))
        .map((line) => line.slice('data:'.length).trimStart())
      return data.length > 0 ? [data.join('\n')] : []
    })
  }
}
