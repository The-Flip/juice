import { describe, expect, it } from 'vitest'
import { ApiError } from '@/api/client'
import type { BulkOperation, OperationPlan, OperationSkip, OperationTarget } from '@/api/schema'
import {
  hearMine,
  keptOperation,
  laterWord,
  openAndClosePanel,
  planText,
  previewProblem,
  progressOf,
  progressText,
  startRefusalText,
  stopRefusalText,
  summaryOf,
  type HeardOperation,
} from './operations'
import type { Session } from './session'

const machine = (name: string, asset_id = `M-${name}`): OperationTarget => ({ asset_id, name })
const outlet = (name: string): OperationTarget => ({ asset_id: null, name })
const skip = (name: string, reason: OperationSkip['reason']): OperationSkip => ({ ...machine(name), reason })

function operation(over: Partial<BulkOperation> = {}): BulkOperation {
  return {
    operation_id: 'op1',
    kind: 'all_off',
    state: 'running',
    started_at: '2026-11-30T12:00:00+00:00',
    started_by: 'dana@example.org',
    targets: [outlet('Spare'), machine('Gorgar'), machine('Comet'), machine('Whirlwind')],
    current: null,
    switched: [],
    failed: [],
    skipped: [],
    ...over,
  }
}

describe('planText', () => {
  const plan = (over: Partial<OperationPlan>): OperationPlan => ({ kind: 'all_off', targets: [], skipped: [], ...over })

  it('says how many machines it switches, and in what order', () => {
    const text = planText(plan({ kind: 'all_on', targets: [machine('Gorgar'), machine('Comet')] }))
    expect(text.title).toBe('Turn all machines on?')
    expect(text.does).toBe('Turns on 2 machines, one at a time, oldest first.')
    expect(text.confirm).toBe('Turn all on')
  })

  it('counts empty outlets apart from machines: they go first, all at once', () => {
    const text = planText(plan({ targets: [outlet('Spare 1'), outlet('Spare 2'), machine('Comet')] }))
    expect(text.does).toBe('Turns off 2 empty outlets at once, then 1 machine, one at a time, oldest first.')
    expect(planText(plan({ kind: 'all_on', targets: [outlet('Spare')] })).does).toBe('Turns on 1 empty outlet.')
  })

  it('says what it leaves alone and why, and names the games in play', () => {
    const text = planText(
      plan({
        targets: [machine('Comet')],
        skipped: [
          skip('Monopoly', 'playing'),
          skip('Star Trek', 'playing'),
          skip('Gorgar', 'locked_on'),
          skip('Blackout', 'already_off'),
          skip('Firepower', 'no_reading'),
        ],
      }),
    )
    expect(text.skips).toBe('Skips 2 being played, 1 locked on, 1 with no reading, 1 already off.')
    expect(text.inPlay).toEqual(['Monopoly', 'Star Trek'])
  })

  it('offers nothing to confirm when there is nothing to switch', () => {
    const text = planText(plan({ kind: 'all_on', skipped: [skip('Comet', 'already_on')] }))
    expect(text.does).toBe('Nothing to turn on.')
    expect(text.skips).toBe('Skips 1 already on.')
    expect(text.confirm).toBeNull()
  })
})

describe('progressOf', () => {
  it('counts what was switched or failed, against everything it will switch', () => {
    const running = operation({ switched: [outlet('Spare')], failed: [{ ...machine('Comet'), error: 'boom' }] })
    expect(progressOf(running)).toEqual({ done: 2, total: 4 })
  })
})

describe('progressText', () => {
  const now = Date.parse('2026-11-30T12:02:30+00:00')

  it('says how far it has got, who started it and when', () => {
    const running = operation({ switched: [outlet('Spare'), machine('Gorgar')], failed: [{ ...machine('Comet'), error: 'boom' }] })
    expect(progressText(running, 'sam@example.org', now)).toBe('Turning off · 3 of 4 · started by Dana 2 min ago')
    expect(progressText({ ...running, kind: 'all_on' }, 'dana@example.org', now)).toBe('Turning on · 3 of 4 · started by you 2 min ago')
  })
})

describe('summaryOf', () => {
  it('says what was switched, machines apart from empty outlets', () => {
    const done = operation({ state: 'complete', switched: [outlet('Spare'), machine('Gorgar'), machine('Comet'), machine('Whirlwind')] })
    expect(summaryOf({ heard: 'live', operation: done }).headline).toBe('Turned off 3 machines and 1 empty outlet.')
    expect(summaryOf({ heard: 'live', operation: { ...done, kind: 'all_on', switched: [machine('Gorgar')] } }).headline).toBe(
      'Turned on 1 machine.',
    )
  })

  it('lists what failed, with why', () => {
    const done = operation({
      state: 'complete',
      switched: [outlet('Spare'), machine('Gorgar')],
      failed: [{ ...machine('Comet'), error: 'strip did not answer' }],
    })
    const summary = summaryOf({ heard: 'live', operation: done })
    expect(summary.headline).toBe('Turned off 1 machine and 1 empty outlet. 1 didn’t turn off.')
    expect(summary.failed).toEqual([{ ...machine('Comet'), error: 'strip did not answer' }])
    expect(summary.failedLabel).toBe('Didn’t turn off')
    expect(summary.tone).toBe('problem')
  })

  it('groups what was skipped by why, naming the machines except those already that way', () => {
    const done = operation({
      state: 'complete',
      switched: [machine('Gorgar')],
      skipped: [skip('Monopoly', 'playing'), skip('Blackout', 'already_off'), skip('Comet', 'already_off')],
    })
    expect(summaryOf({ heard: 'live', operation: done }).skipped).toEqual([
      { why: 'Being played', count: 1, machines: [skip('Monopoly', 'playing')] },
      { why: 'Already off', count: 2, machines: [] },
    ])
  })

  it('says how far a stopped run got', () => {
    const stopped = operation({ state: 'cancelled', switched: [outlet('Spare'), machine('Gorgar')] })
    expect(summaryOf({ heard: 'live', operation: stopped }).headline).toBe('Stopped after 2 of 4. Turned off 1 machine and 1 empty outlet.')
  })

  it('says when it lost track of a run, and how far it had heard', () => {
    const lost = operation({ switched: [outlet('Spare')] })
    const summary = summaryOf({ heard: 'lost', operation: lost })
    expect(summary.headline).toBe('Lost track of turning off at 1 of 4: the connection dropped. Check the machines above.')
    expect(summary.tone).toBe('problem')
  })

  it('says when there was nothing to do', () => {
    const done = operation({ state: 'complete', targets: [], skipped: [skip('Comet', 'already_off')] })
    expect(summaryOf({ heard: 'live', operation: done }).headline).toBe('Nothing needed turning off.')
  })
})

describe('laterWord', () => {
  const running = operation({ switched: [outlet('Spare')] })

  it('takes a new operation, and more progress on the same one', () => {
    expect(laterWord(null, running)).toBe(running)
    const further = operation({ switched: [outlet('Spare'), machine('Gorgar')] })
    expect(laterWord({ heard: 'live', operation: running }, further)).toBe(further)
    const next = operation({ operation_id: 'op2' })
    expect(laterWord({ heard: 'live', operation: running }, next)).toBe(next)
  })

  it('keeps what it heard over an older word of the same run, such as a late 202', () => {
    const start = operation()
    expect(laterWord({ heard: 'live', operation: running }, start)).toBeNull()
    const ended = operation({ state: 'complete', switched: [outlet('Spare')] })
    expect(laterWord({ heard: 'live', operation: ended }, operation({ switched: [outlet('Spare')] }))).toBeNull()
  })

  it('takes a fuller word of how a run ended', () => {
    const ended = operation({ state: 'cancelled', switched: [outlet('Spare')] })
    const fuller = operation({ state: 'cancelled', switched: [outlet('Spare'), machine('Gorgar')] })
    expect(laterWord({ heard: 'live', operation: ended }, fuller)).toBe(fuller)
    expect(laterWord({ heard: 'live', operation: fuller }, ended)).toBeNull()
  })

  it('takes the end of a run it had lost track of', () => {
    const ended = operation({ state: 'complete', switched: [outlet('Spare')] })
    expect(laterWord({ heard: 'lost', operation: running }, ended)).toBe(ended)
  })
})

describe('hearMine', () => {
  const mine: HeardOperation = { heard: 'live', operation: operation() }

  it('follows the run this device started, and nothing else', () => {
    const further = operation({ switched: [outlet('Spare')] })
    expect(hearMine(mine, further)).toEqual({ heard: 'live', operation: further })
    expect(hearMine(null, further)).toBeNull()
  })

  it('keeps how it ended through someone else’s run', () => {
    const ended: HeardOperation = { heard: 'live', operation: operation({ state: 'complete' }) }
    expect(hearMine(ended, operation({ operation_id: 'op2', started_by: 'lee@example.org' }))).toBe(ended)
  })

  it('loses track of it when another run is going instead', () => {
    expect(hearMine(mine, operation({ operation_id: 'op2' }))).toEqual({ heard: 'lost', operation: mine.operation })
  })
})

describe('openAndClosePanel', () => {
  const operator: Session = { kind: 'signed_in', name: 'Dana', actor: 'dana@example.org', canControlPower: true }
  const viewer: Session = { kind: 'signed_in', name: 'Sam', actor: 'sam@example.org', canControlPower: false }
  const running: HeardOperation = { heard: 'live', operation: operation() }
  const ended: HeardOperation = { heard: 'live', operation: operation({ state: 'complete' }) }
  const buttons = { kind: 'buttons' } as const

  it('shows a visitor nothing', () => {
    expect(openAndClosePanel({ kind: 'visitor' }, running, null, null)).toEqual({ kind: 'hidden' })
    expect(openAndClosePanel({ kind: 'ended' }, null, ended, null)).toEqual({ kind: 'hidden' })
  })

  it('offers the buttons to someone who can switch machines, when nothing is running', () => {
    expect(openAndClosePanel(operator, null, null, null)).toEqual({ kind: 'shown', summary: null, now: buttons })
    expect(openAndClosePanel(viewer, null, null, null)).toEqual({ kind: 'hidden' })
  })

  it('shows a run in place of the buttons, and lets only an operator stop it', () => {
    expect(openAndClosePanel(operator, running, null, null)).toEqual({
      kind: 'shown',
      summary: null,
      now: { kind: 'running', operation: running.operation, stop: 'offered' },
    })
    expect(openAndClosePanel(viewer, running, null, null)).toEqual({
      kind: 'shown',
      summary: null,
      now: { kind: 'running', operation: running.operation, stop: 'not_allowed' },
    })
  })

  it('says a run is stopping once Stop was answered, until it ends: it stops between machines', () => {
    expect(openAndClosePanel(operator, running, running, 'op1')).toMatchObject({ now: { stop: 'asked' } })
    expect(openAndClosePanel(operator, running, running, 'an-earlier-run')).toMatchObject({ now: { stop: 'offered' } })
  })

  it('shows how a run this device started ended, above the buttons, until it is dismissed', () => {
    expect(openAndClosePanel(operator, ended, ended, null)).toEqual({ kind: 'shown', summary: ended, now: buttons })
    const lost: HeardOperation = { heard: 'lost', operation: operation() }
    expect(openAndClosePanel(operator, lost, lost, null)).toEqual({ kind: 'shown', summary: lost, now: buttons })
  })

  it('doesn’t show how someone else’s run ended', () => {
    expect(openAndClosePanel(operator, ended, null, null)).toEqual({ kind: 'shown', summary: null, now: buttons })
    expect(openAndClosePanel(viewer, ended, null, null)).toEqual({ kind: 'hidden' })
  })

  it('keeps that summary while someone else’s run goes', () => {
    const theirs = operation({ operation_id: 'op2', started_by: 'lee@example.org' })
    expect(openAndClosePanel(operator, { heard: 'live', operation: theirs }, ended, null)).toEqual({
      kind: 'shown',
      summary: ended,
      now: { kind: 'running', operation: theirs, stop: 'offered' },
    })
  })

  it('waits for the stream to say its own run is still going: it may have ended while away', () => {
    expect(openAndClosePanel(operator, null, running, null)).toEqual({ kind: 'shown', summary: null, now: buttons })
  })
})

describe('startRefusalText', () => {
  it('names who is already running one', () => {
    const error = new ApiError(409, 'operation_in_progress', 'busy', { operation: operation({ kind: 'all_on' }) })
    expect(startRefusalText(error)).toBe('Dana is already turning everything on.')
  })

  it('says when juice can’t reach the strips', () => {
    const error = new ApiError(409, 'not_controllable', 'the collector is offline')
    expect(startRefusalText(error)).toBe('Couldn’t start: the collector is offline')
  })

  it('says when the session ended or the account can’t, and when juice didn’t answer', () => {
    expect(startRefusalText(new ApiError(401, 'unauthenticated', 'x'))).toBe('Your session ended. Sign in again to switch machines.')
    expect(startRefusalText(new ApiError(403, 'forbidden', 'x'))).toBe('Your account can’t switch machines.')
    expect(startRefusalText(new TypeError('Failed to fetch'))).toBe('Couldn’t reach juice, so it may not have started. Check the machines above.')
  })
})

describe('stopRefusalText', () => {
  it('says so plainly when the run had already ended', () => {
    expect(stopRefusalText(new ApiError(404, 'unknown_operation', 'no running operation with id 9f2c'))).toBe('It had already finished.')
  })

  it('says the run may go on', () => {
    expect(stopRefusalText(new ApiError(500, 'internal', 'database is locked'))).toBe('Couldn’t stop it: database is locked')
    expect(stopRefusalText(new TypeError('Failed to fetch'))).toBe('Couldn’t reach juice, so it may still be running.')
  })
})

describe('previewProblem', () => {
  it('says the session ended, rather than to try again', () => {
    expect(previewProblem(new ApiError(401, 'unauthenticated', 'x'))).toBe('Your session ended. Sign in again to switch machines.')
    expect(previewProblem(new TypeError('Failed to fetch'))).toMatch(/Can’t reach juice/)
  })
})

describe('keptOperation', () => {
  it('takes a run as this device kept it, and nothing else', () => {
    const kept: HeardOperation = { heard: 'live', operation: operation({ state: 'complete' }) }
    expect(keptOperation(JSON.parse(JSON.stringify(kept)))).toEqual(kept)
    expect(keptOperation({ heard: 'live', operation: { kind: 'all_off' } })).toBeNull()
    expect(keptOperation('nonsense')).toBeNull()
    expect(keptOperation(null)).toBeNull()
  })
})
