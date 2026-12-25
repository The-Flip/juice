import { describe, expect, it } from 'vitest'
import type { PowerEvent } from '@/api/schema'
import { ApiError } from '@/api/client'
import { recentEntries, recentLoadProblem, whenText } from './events'

const at = (minute: number) => new Date(2026, 10, 30, 14, minute).toISOString()

let id = 100
function event(over: Partial<PowerEvent>): PowerEvent {
  id -= 1
  return {
    event_id: id,
    ts: at(0),
    action: 'turn_off',
    source: 'individual',
    result: 'ok',
    actor: 'sam@example.org',
    error: null,
    operation_id: null,
    machine: { name: 'Whirlwind', asset_id: 'M0021' },
    plug_id: 21,
    lock_mode: null,
    message: null,
    ...over,
  }
}

const texts = (events: PowerEvent[], me: string | null = 'dana@example.org') => recentEntries(events, me).map((e) => e.text)

describe('recentEntries', () => {
  it('gives as many as asked for, for a graph', () => {
    const events = Array.from({ length: 8 }, (_, i) => ({
      event_id: 100 - i, ts: '2026-12-20T18:00:00+00:00', action: 'turn_on' as const, source: 'individual' as const,
      result: 'ok' as const, actor: 'dana@example.org', error: null, operation_id: null, machine: null, plug_id: 1,
      lock_mode: null, message: null,
    }))
    expect(recentEntries(events, null)).toHaveLength(5)
    expect(recentEntries(events, null, 8)).toHaveLength(8)
  })
  it('says who switched the game, and you when it was you', () => {
    expect(
      texts([event({ actor: 'dana@example.org', action: 'turn_on' }), event({ actor: 'sam@example.org' })]),
    ).toEqual(['You turned this on', 'Sam turned this off'])
  })

  it('names a bulk run by its button', () => {
    expect(texts([event({ source: 'all_off' }), event({ source: 'all_on', action: 'turn_on' })])).toEqual([
      'Sam turned this off with All off',
      'Sam turned this on with All on',
    ])
  })

  it('gives the reason for a failure or a refusal, as a problem', () => {
    const entries = recentEntries(
      [
        event({ result: 'error', error: 'strip did not answer' }),
        event({ result: 'refused', action: 'turn_on', error: 'machine is startup-locked' }),
        event({ result: 'error', source: 'all_on', action: 'turn_on', error: 'strip did not answer' }),
      ],
      null,
    )
    expect(entries.map((e) => e.text)).toEqual([
      'Sam couldn’t turn this off: strip did not answer',
      'Sam couldn’t turn this on: machine is startup-locked',
      'Sam couldn’t turn this on with All on: strip did not answer',
    ])
    expect(entries.map((e) => e.tone)).toEqual(['problem', 'problem', 'problem'])
  })

  it('makes one entry of a reboot’s two halves', () => {
    const entries = recentEntries(
      [
        event({ source: 'reboot', action: 'turn_on', ts: at(1) }),
        event({ source: 'reboot', action: 'turn_off', ts: at(0) }),
        event({ action: 'turn_on', ts: at(0) }),
      ],
      null,
    )
    expect(entries.map((e) => e.text)).toEqual(['Sam rebooted this', 'Sam turned this on'])
    // The time it came back on: when the reboot was done.
    expect(entries[0]?.at).toBe(Date.parse(at(1)))
  })

  it('says when a reboot left the game off', () => {
    expect(
      texts([
        event({ source: 'reboot', action: 'turn_on', result: 'refused', error: 'machine was locked during reboot' }),
        event({ source: 'reboot', action: 'turn_off' }),
      ]),
    ).toEqual(['Sam’s reboot left this off: machine was locked during reboot'])
  })

  it('says when a reboot couldn’t start', () => {
    expect(texts([event({ source: 'reboot', result: 'error', error: 'strip did not answer' })])).toEqual([
      'Sam couldn’t reboot this: strip did not answer',
    ])
  })

  it('says a reboot was started when its second half isn’t there yet', () => {
    expect(texts([event({ source: 'reboot' })])).toEqual(['Sam started a reboot'])
  })

  it('pairs a reboot’s halves however long its retries took', () => {
    expect(
      texts([
        event({ source: 'reboot', action: 'turn_on', ts: at(9) }),
        event({ source: 'reboot', action: 'turn_off', ts: at(0) }),
      ]),
    ).toEqual(['Sam rebooted this'])
  })

  it('says why the old pages refused a reboot', () => {
    expect(texts([event({ source: 'reboot', action: 'reboot', result: 'refused', error: 'machine is locked' })])).toEqual([
      'Sam couldn’t reboot this: machine is locked',
    ])
  })

  it('doesn’t pair the halves of two people’s reboots', () => {
    expect(
      texts([
        event({ source: 'reboot', action: 'turn_on', actor: 'sam@example.org' }),
        event({ source: 'reboot', action: 'turn_off', actor: 'dana@example.org' }),
      ]),
    ).toEqual(['Sam rebooted this', 'You started a reboot'])
  })

  it('says what juice did on its own', () => {
    expect(
      texts([
        event({ action: 'report', source: 'flipfix', actor: 'system', error: 'FlipFix: filed unplayable report #12' }),
        event({ source: 'overload', actor: 'system', error: '812W sustained vs 140W baseline' }),
        event({ source: 'overload', actor: 'system', result: 'shadow', error: '812W sustained vs 140W baseline' }),
        event({ source: 'overload', actor: 'system', result: 'error', error: 'strip did not answer' }),
        event({ action: 'report', source: 'flipfix', actor: 'system', result: 'error', error: 'FlipFix: FAILED to append to open report #12' }),
      ]),
    ).toEqual([
      'juice reported this to FlipFix: filed unplayable report #12',
      'juice turned this off for drawing too much: 812W sustained vs 140W baseline',
      'juice would have turned this off for drawing too much (overload protection is in shadow mode): 812W sustained vs 140W baseline',
      'juice couldn’t turn this off for drawing too much: strip did not answer',
      'juice couldn’t report this to FlipFix: FAILED to append to open report #12',
    ])
  })

  it('says what the detectors on trial noticed, and that the game was left on', () => {
    const found = [
      event({ source: 'fuse', actor: 'system', result: 'shadow', error: 'averaging about 190 W; its limit is 154 W' }),
      event({ source: 'stuck_load', actor: 'system', result: 'shadow', error: 'a steady 88 W for over 90 seconds; it idles at 44 W' }),
    ]
    expect(texts(found)).toEqual([
      'juice noticed this drawing more than hard play does, and left it on (a detector on trial): averaging about 190 W; its limit is 154 W',
      'juice noticed what may be a coil stuck on, and left it on (a detector on trial): a steady 88 W for over 90 seconds; it idles at 44 W',
    ])
    // A graph writes these along its height, where a sentence would not fit.
    expect(recentEntries(found, null).map((entry) => entry.short)).toEqual(['juice: high draw', 'juice: stuck coil?'])
  })

  it('says who locked the game which way and why, and who unlocked it', () => {
    expect(
      texts([
        event({ action: 'lock', lock_mode: 'off', message: 'Left flipper coil out' }),
        event({ action: 'lock', lock_mode: 'on', actor: 'dana@example.org' }),
        event({ action: 'unlock' }),
      ]),
    ).toEqual(['Sam locked this off: “Left flipper coil out”', 'You locked this on', 'Sam unlocked this'])
  })

  it('makes one entry of an overload shutdown and the lock it set', () => {
    // Newest first: the lock, then the shutdown it followed.
    const lock = event({ action: 'lock', lock_mode: 'off', source: 'overload', actor: 'system', message: 'Drew too much power: 812 W sustained against a 140 W baseline' })
    const off = event({ source: 'overload', actor: 'system', error: '812W sustained vs 140W baseline' })
    expect(texts([lock, off, event({ actor: 'sam@example.org', action: 'turn_on' })])).toEqual([
      'juice turned this off for drawing too much, and locked it off: 812W sustained vs 140W baseline',
      'Sam turned this on',
    ])
    // A lock juice set without the shutdown beside it (the log cut there) still says itself.
    expect(texts([lock])).toEqual(['juice locked this off: “Drew too much power: 812 W sustained against a 140 W baseline”'])
  })

  it('says who put the game on an outlet, or took it off one', () => {
    expect(
      texts([
        event({ action: 'assign', operation_id: 'r2', message: 'Whirlwind - M0021' }),
        event({ action: 'unassign', operation_id: 'r1', actor: 'dana@example.org', message: 'Unused' }),
      ]),
    ).toEqual(['Sam put this on an outlet', 'You took this off its outlet'])
  })

  it('says who named an outlet, for when outlets have a history of their own', () => {
    expect(
      texts([
        event({ action: 'label', message: 'East Neon' }),
        event({ action: 'label', message: 'Unused', actor: 'dana@example.org' }),
        event({ action: 'label', result: 'error', error: 'label refused' }),
      ]),
    ).toEqual(['Sam named this outlet “East Neon”', 'You marked this outlet unused', 'Sam couldn’t name this outlet: label refused'])
  })

  it('makes one entry of a move’s two outlets', () => {
    // Newest first: the new outlet's label, then the old one cleared, one change.
    const onto = event({ action: 'assign', operation_id: 'r1', plug_id: 22, message: 'Whirlwind - M0021' })
    const off = event({ action: 'unassign', operation_id: 'r1', plug_id: 21, message: 'Unused' })
    expect(texts([onto, off, event({ action: 'turn_on' })])).toEqual(['Sam moved this to another outlet', 'Sam turned this on'])
  })

  it('says a move that failed on the new outlet as its two halves', () => {
    // The game is now on no outlet: "moved" in the done tone would hide that.
    const onto = event({ action: 'assign', operation_id: 'r1', plug_id: 22, result: 'error', error: 'label refused' })
    const off = event({ action: 'unassign', operation_id: 'r1', plug_id: 21, message: 'Unused' })
    const entries = recentEntries([onto, off], null)
    expect(entries.map((e) => e.text)).toEqual(['Sam couldn’t put this on an outlet: label refused', 'Sam took this off its outlet'])
    expect(entries.map((e) => e.tone)).toEqual(['problem', 'done'])
  })

  it('says “Your” only of your own reboot, whatever someone else is called', () => {
    // `who` makes "You" of an actor you@…: their reboot is still theirs.
    const on = event({ source: 'reboot', action: 'turn_on', result: 'error', actor: 'you@example.org', error: 'strip did not answer' })
    const off = event({ source: 'reboot', action: 'turn_off', actor: 'you@example.org' })
    expect(texts([on, off])).not.toContain('Your reboot left this off: strip did not answer')
  })

  it('doesn’t pair two changes', () => {
    const onto = event({ action: 'assign', operation_id: 'r2' })
    const off = event({ action: 'unassign', operation_id: 'r1' })
    expect(texts([onto, off])).toEqual(['Sam put this on an outlet', 'Sam took this off its outlet'])
  })

  it('says why a label couldn’t be written', () => {
    const entries = recentEntries(
      [
        event({ action: 'unassign', result: 'error', error: 'the strip did not answer' }),
        event({ action: 'assign', result: 'error', error: 'label refused' }),
      ],
      null,
    )
    expect(entries.map((e) => e.text)).toEqual([
      'Sam couldn’t take this off its outlet: the strip did not answer',
      'Sam couldn’t put this on an outlet: label refused',
    ])
    expect(entries.map((e) => e.tone)).toEqual(['problem', 'problem'])
  })

  it('says why a FlipFix report failed', () => {
    expect(
      texts([event({ action: 'report', source: 'flipfix', actor: 'system', result: 'error', error: 'FlipFix report failed (status 500)' })]),
    ).toEqual(['juice couldn’t report this to FlipFix: FlipFix report failed (status 500)'])
  })

  it('keeps the last five', () => {
    const many = Array.from({ length: 8 }, (_, i) => event({ ts: at(10 - i) }))
    expect(recentEntries(many, null)).toHaveLength(5)
  })

  it('gives each entry a key of its own', () => {
    const entries = recentEntries(
      [event({ source: 'reboot', action: 'turn_on' }), event({ source: 'reboot', action: 'turn_off' }), event({})],
      null,
    )
    expect(new Set(entries.map((e) => e.key)).size).toBe(entries.length)
  })
})

describe('whenText', () => {
  const now = new Date(2026, 10, 30, 14, 30).getTime()

  it('counts minutes within the hour', () => {
    expect(whenText(now - 20_000, now)).toBe('just now')
    expect(whenText(now - 2 * 60_000, now)).toBe('2 min ago')
    expect(whenText(now - 59 * 60_000, now)).toBe('59 min ago')
  })

  it('gives the clock time earlier today', () => {
    expect(whenText(new Date(2026, 10, 30, 9, 2).getTime(), now)).toBe('9:02 AM')
  })

  it('gives the day this week, and the date before that', () => {
    expect(whenText(new Date(2026, 10, 29, 21, 15).getTime(), now)).toBe('Sun 9:15 PM')
    expect(whenText(new Date(2026, 10, 24, 9, 2).getTime(), now)).toBe('Tue 9:02 AM')
    expect(whenText(new Date(2026, 10, 23, 9, 2).getTime(), now)).toBe('Nov 23')
    expect(whenText(new Date(2025, 10, 23, 9, 2).getTime(), now)).toBe('Nov 23, 2025')
  })

  it('treats a time a little ahead of this clock as just now', () => {
    expect(whenText(now + 30_000, now)).toBe('just now')
  })
})

describe('recentLoadProblem', () => {
  it('says what failed, and juice’s reason when it gave one', () => {
    expect(recentLoadProblem(new ApiError(500, 'internal', 'database is locked'))).toBe(
      'Couldn’t load who did what recently: database is locked',
    )
    expect(recentLoadProblem(new TypeError('Failed to fetch'))).toBe('Couldn’t load who did what recently: juice can’t be reached')
    expect(recentLoadProblem(new Error('?'))).toBe('Couldn’t load who did what recently.')
  })
})
