// Keeping the floor store fed from /api/v2/stream, all day, on its own:
// reconnect with backoff, notice a connection that has gone silent, and
// re-read what the screen shows whenever the stream says it missed something.
import { SseParser } from '@/api/sse'
import { hasEnded } from '@/domain/commands'
import type { StreamFrame } from '@/api/schema'
import { follow, NEW_LINK, reconnectDelay, resyncDelay, type Link } from '@/domain/stream'
import { useFloor } from './store'

// The server sends a heartbeat every 15 s while idle; this is two missed ones
// and some slack. Longer with nothing at all, and the connection is dead.
const SILENCE_MS = 35_000

// A connection that lasted this long was a working one, so the backoff starts
// again from the beginning. A hello alone proves nothing: a server that
// greets and then drops every connection must still be backed off from.
const STEADY_MS = 10_000

/**
 * Starts the stream and returns the function that stops it. `resync` re-reads
 * whatever the screen shows, and rejects if it couldn't; the live fields are
 * cleared only after a re-read worked, so a stale tick never sits over a
 * fresh read, and a failed re-read leaves the latest the stream said.
 * `commandEnded` is told the game whenever a command on one ends, or it is
 * locked or unlocked, so what the screen read about it (who did what) can be
 * read again. `floorMapMayHaveChanged` is told the saved layout's version when
 * the stream says someone saved the floor map, which is otherwise read only
 * once; and null on every hello and after missed frames, since a save made
 * while this client wasn't listening sends it no frame. `wiringChanged` is
 * told when a strip is renamed, a game moves outlets or an outlet's label
 * changes, so what the screen read of the strips can be read again; both re-read the games as well,
 * which say what strip and outlet each is on. `outletCommandEnded` is told
 * when a command on an outlet with no game ends: its status changes only in
 * a read of the strips, since ticks are per game.
 */
export function startFloorStream(
  resync: () => Promise<unknown>,
  commandEnded: (assetId: string) => void,
  floorMapMayHaveChanged: (version: string | null) => void,
  wiringChanged: () => void,
  outletCommandEnded: () => void,
  calibrationChanged: () => void,
): () => void {
  const stop = new AbortController()
  const floor = useFloor.getState()
  let link: Link = NEW_LINK
  let failures = 0

  let lastResyncAt: number | null = null
  let resyncTimer: ReturnType<typeof setTimeout> | undefined
  let resyncing = false
  let resyncAgain = false

  function requestResync() {
    if (resyncing) {
      // What is being read may predate what was just missed: read once more after.
      resyncAgain = true
      return
    }
    if (resyncTimer !== undefined) return
    resyncTimer = setTimeout(() => {
      resyncTimer = undefined
      resyncing = true
      lastResyncAt = Date.now()
      const liveBefore = useFloor.getState().live
      resync()
        // The read replaces what the ticks said, unless a tick came while it
        // ran: that one may be newer than the read, and is kept.
        .then(() => {
          if (useFloor.getState().live === liveBefore) floor.clearLive()
        })
        // The screen's own read shows its error; this says why it was reading.
        .catch((error: unknown) => console.error('juice: re-reading for the live stream failed', error))
        .finally(() => {
          resyncing = false
          if (resyncAgain && !stop.signal.aborted) {
            resyncAgain = false
            requestResync()
          }
        })
    }, resyncDelay(Date.now(), lastResyncAt))
  }

  function take(frame: StreamFrame) {
    const step = follow(link, frame)
    link = step.link
    if (frame.type === 'hello') {
      floor.setConnection('live')
      if (frame.current_operation) floor.takeOperation(frame.current_operation)
      else floor.noOperationRunning()
      // Signed in only: a visitor's hello has none, and is never told of a change.
      if (frame.current_relabel) floor.takeRelabel(frame.current_relabel)
      else floor.noRelabelRunning()
      floor.takeUnreachable(frame.infrastructure)
    }
    if (frame.type === 'infrastructure') floor.takeUnreachable(frame.infrastructure)
    if (frame.type === 'operation') floor.takeOperation(frame.operation)
    if (frame.type === 'reading_tick') floor.takeTick(frame)
    if (frame.type === 'command') {
      floor.takeCommand(frame)
      if (hasEnded(frame.phase)) {
        if (frame.asset_id === null) outletCommandEnded()
        else commandEnded(frame.asset_id)
      }
    }
    // A lock changes what the game offers and adds to what was done to it, as
    // a command does when it ends; there is no tick to carry it. Read both again.
    if (frame.type === 'lock') {
      commandEnded(frame.asset_id)
      requestResync()
    }
    // A label change on the game, once it ends, adds to what was done to it,
    // failed or not; a failed write sends no `assignments` to say so.
    if (frame.type === 'relabel') {
      floor.takeRelabel(frame.relabel)
      if (frame.relabel.state !== 'running') {
        // A naming has no game whose Recent to read again.
        if (frame.relabel.asset_id !== null) commandEnded(frame.relabel.asset_id)
        // A naming moves no game, so no `assignments` frame says the label changed.
        if (frame.relabel.kind === 'label') wiringChanged()
      }
    }
    // Either changes what a game says of its outlet (its strip's name, or
    // which strip it is on): read the games again too.
    if (frame.type === 'strip' || frame.type === 'assignments') {
      wiringChanged()
      requestResync()
    }
    if (frame.type === 'calibration') calibrationChanged()
    if (frame.type === 'floor_map') floorMapMayHaveChanged(frame.version)
    else if (step.resync || frame.type === 'hello') floorMapMayHaveChanged(null)
    // Frames were missed, among them perhaps how a change ended: until word
    // of it comes again, say so rather than show it running for good.
    if (step.resync && frame.type !== 'hello') floor.noRelabelRunning()
    // Every hello re-reads, the first one too: what the screen read before
    // this connection was subscribed may have changed in between, and a
    // command that ended then would never be heard of.
    if (step.resync || frame.type === 'hello') {
      requestResync()
    }
  }

  async function readOnce() {
    // Aborted by stop(), by the device going offline, or when the line goes quiet.
    const connection = new AbortController()
    const giveUp = () => connection.abort()
    let lastBytesAt = Date.now()
    // A phone asleep runs no timers, so the watchdog may not have fired; look
    // at the clock as soon as the page is seen again.
    const onVisible = () => {
      if (document.visibilityState !== 'hidden' && Date.now() - lastBytesAt > SILENCE_MS) giveUp()
    }
    stop.signal.addEventListener('abort', giveUp)
    window.addEventListener('offline', giveUp)
    document.addEventListener('visibilitychange', onVisible)
    let watchdog: ReturnType<typeof setTimeout> | undefined
    const heard = () => {
      lastBytesAt = Date.now()
      clearTimeout(watchdog)
      watchdog = setTimeout(giveUp, SILENCE_MS)
    }
    try {
      heard()
      const response = await fetch('/api/v2/stream', {
        headers: { accept: 'text/event-stream' },
        signal: connection.signal,
      })
      if (!response.ok || !response.body) throw new Error(`the stream answered ${response.status}`)
      const reader = response.body.getReader()
      connection.signal.addEventListener('abort', () => {
        // Ends the read below at once. It rejects when the read is already
        // over, which is the outcome wanted either way.
        reader.cancel().catch(() => undefined)
      })
      const decoder = new TextDecoder()
      const parser = new SseParser()
      for (;;) {
        const { value, done } = await reader.read()
        if (done) {
          if (connection.signal.aborted && !stop.signal.aborted) throw new Error('gave up on a silent or offline stream')
          return
        }
        heard()
        for (const data of parser.push(decoder.decode(value, { stream: true }))) {
          take(JSON.parse(data) as StreamFrame)
        }
      }
    } finally {
      clearTimeout(watchdog)
      stop.signal.removeEventListener('abort', giveUp)
      window.removeEventListener('offline', giveUp)
      document.removeEventListener('visibilitychange', onVisible)
    }
  }

  async function run() {
    while (!stop.signal.aborted) {
      const openedAt = Date.now()
      try {
        await readOnce()
      } catch (error) {
        if (stop.signal.aborted) return
        console.warn('juice: the live stream dropped; reconnecting', error)
      }
      if (stop.signal.aborted) return
      floor.setConnection('down')
      failures = Date.now() - openedAt >= STEADY_MS ? 1 : failures + 1
      await waitToReconnect(reconnectDelay(failures), stop.signal)
    }
  }

  void run()
  return () => {
    stop.abort()
    clearTimeout(resyncTimer)
  }
}

/** Waits `ms`, or less: the device coming back online is worth trying at once. */
function waitToReconnect(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer)
      window.removeEventListener('online', done)
      signal.removeEventListener('abort', done)
      resolve()
    }
    const timer = setTimeout(done, ms)
    window.addEventListener('online', done)
    signal.addEventListener('abort', done)
  })
}
