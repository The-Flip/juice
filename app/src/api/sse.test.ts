import { describe, expect, it } from 'vitest'
import { SseParser } from './sse'

describe('SseParser', () => {
  it('yields one data payload per event', () => {
    const parser = new SseParser()
    expect(parser.push('data: {"seq":1}\n\n')).toEqual(['{"seq":1}'])
  })

  it('holds an event split across reads until its blank line arrives', () => {
    const parser = new SseParser()
    expect(parser.push('data: {"se')).toEqual([])
    expect(parser.push('q":1}\n')).toEqual([])
    expect(parser.push('\n')).toEqual(['{"seq":1}'])
  })

  it('yields every event in a read that carries several', () => {
    const parser = new SseParser()
    expect(parser.push('data: {"seq":1}\n\ndata: {"seq":2}\n\ndata: {"se')).toEqual(['{"seq":1}', '{"seq":2}'])
  })

  it('skips comment frames, the heartbeat', () => {
    const parser = new SseParser()
    expect(parser.push(': ping\n\n')).toEqual([])
  })

  it('accepts CRLF line endings', () => {
    const parser = new SseParser()
    expect(parser.push('data: {"seq":1}\r\n\r\n')).toEqual(['{"seq":1}'])
  })
})
