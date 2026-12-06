import { describe, expect, it } from 'vitest'
import type { Change as MapChange } from './floorEdit'
import {
  firstChoice,
  handedOver,
  notPluggedIn,
  outletQuestions,
  outletRunHeadline,
  outletsChosenByOthers,
  outletStateText,
  outletSteps,
  outletStepText,
  stillChanging,
  type OutletChoice,
  type OutletRun,
} from './floorOutlets'
import { outlet, strip, withGame } from '@/test-strips'

const ROW_1 = strip('A', 'Row 1', [withGame(1, 1, 'M0001', 'Comet'), withGame(2, 2, 'M0002', 'Cyclone'), outlet(3, 3)])
const ROW_2 = strip('B', 'Row 2', [withGame(4, 1, 'M0003', 'Eight Ball'), outlet(5, 2)])
const STRIPS = [ROW_1, ROW_2]
const NAMES: Record<string, string> = { M0001: 'Comet', M0002: 'Cyclone', M0003: 'Eight Ball', M0010: 'Gorgar', M0011: 'Hyperball' }
const nameOf = (assetId: string) => NAMES[assetId] ?? assetId

// Gorgar replaces Comet at A1; Cyclone, on an outlet, moves; Eight Ball and
// Hyperball (on no outlet) come off the map.
const DRAFT: MapChange[] = [
  { asset_id: 'M0001', kind: 'taken_off', from: { column: 1, row: 1 } },
  { asset_id: 'M0010', kind: 'placed', to: { column: 1, row: 1 } },
  { asset_id: 'M0002', kind: 'moved', from: { column: 1, row: 2 }, to: { column: 2, row: 2 } },
  { asset_id: 'M0003', kind: 'taken_off', from: { column: 4, row: 9 } },
  { asset_id: 'M0011', kind: 'taken_off', from: { column: 5, row: 9 } },
]

const COMET = { assetId: 'M0001', name: 'Comet', outlet: { plugId: 1, where: 'Row 1, outlet 1', stripPath: '/outlets/A' } }
const EIGHT_BALL = { assetId: 'M0003', name: 'Eight Ball', outlet: { plugId: 4, where: 'Row 2, outlet 1', stripPath: '/outlets/B' } }
const QUESTIONS = outletQuestions(DRAFT, STRIPS, nameOf)
const [GORGAR, CYCLONE] = QUESTIONS.arriving

describe('outletQuestions', () => {
  it('asks about every game arriving, with its outlet, and pairs one with the game that left its spot', () => {
    expect(QUESTIONS.arriving).toEqual([
      { assetId: 'M0010', name: 'Gorgar', newToMap: true, on: null, pair: COMET },
      { assetId: 'M0002', name: 'Cyclone', newToMap: false, on: { plugId: 2, where: 'Row 1, outlet 2', stripPath: '/outlets/A' }, pair: null },
    ])
  })

  it('asks about every game leaving that is on an outlet, and no other', () => {
    expect(QUESTIONS.leaving).toEqual([COMET, EIGHT_BALL])
  })

  it('pairs no game with one that left on no outlet: there is no outlet to hand over', () => {
    const draft: MapChange[] = [
      { asset_id: 'M0011', kind: 'taken_off', from: { column: 5, row: 9 } },
      { asset_id: 'M0010', kind: 'placed', to: { column: 5, row: 9 } },
    ]
    expect(outletQuestions(draft, STRIPS, nameOf).arriving).toEqual([{ assetId: 'M0010', name: 'Gorgar', newToMap: true, on: null, pair: null }])
  })
})

describe('firstChoice', () => {
  it('is the outlet of the game it replaces, for a game new to the map on no outlet', () => {
    expect(firstChoice(GORGAR!)).toEqual({ kind: 'pair' })
  })

  it('is no change for a game already on the map: it may only have been pushed there', () => {
    expect(firstChoice({ ...GORGAR!, newToMap: false })).toEqual({ kind: 'no_change' })
  })

  it('is no change otherwise: a game on an outlet keeps it unless told', () => {
    expect(firstChoice(CYCLONE!)).toEqual({ kind: 'no_change' })
    expect(firstChoice({ ...CYCLONE!, pair: COMET })).toEqual({ kind: 'no_change' })
    expect(firstChoice({ ...GORGAR!, pair: null })).toEqual({ kind: 'no_change' })
  })
})

describe('outletSteps', () => {
  it('as first chosen: the new game onto the old one’s outlet in one change, then the rest freed', () => {
    expect(outletSteps(QUESTIONS, {}, new Set(), STRIPS)).toEqual([
      { kind: 'put', assetId: 'M0010', name: 'Gorgar', plugId: 1, where: 'Row 1, outlet 1', stripPath: '/outlets/A', replacing: COMET },
      { kind: 'free', assetId: 'M0003', name: 'Eight Ball', plugId: 4, where: 'Row 2, outlet 1', stripPath: '/outlets/B', replacing: null },
    ])
  })

  it('frees the old game’s outlet when the new one isn’t put on it', () => {
    const steps = outletSteps(QUESTIONS, { M0010: { kind: 'no_change' } }, new Set(), STRIPS)
    expect(steps.map((each) => [each.kind, each.assetId])).toEqual([
      ['free', 'M0001'],
      ['free', 'M0003'],
    ])
  })

  it('puts a game on another outlet chosen, moving one already on an outlet', () => {
    const choices: Record<string, OutletChoice> = { M0010: { kind: 'outlet', plugId: 5 }, M0002: { kind: 'outlet', plugId: 3 } }
    const steps = outletSteps(QUESTIONS, choices, new Set(), STRIPS)
    expect(steps.map((each) => [each.kind, each.assetId, each.where])).toEqual([
      ['put', 'M0010', 'Row 2, outlet 2'],
      ['put', 'M0002', 'Row 1, outlet 3'],
      ['free', 'M0001', 'Row 1, outlet 1'],
      ['free', 'M0003', 'Row 2, outlet 1'],
    ])
  })

  it('frees none that were unticked', () => {
    const steps = outletSteps(QUESTIONS, { M0010: { kind: 'no_change' } }, new Set(['M0001', 'M0003']), STRIPS)
    expect(steps).toEqual([])
  })

  it('ignores a choice for a game the draft no longer moves', () => {
    expect(outletSteps(QUESTIONS, { M0099: { kind: 'outlet', plugId: 3 } }, new Set(), STRIPS)).toHaveLength(2)
  })
})

describe('handedOver', () => {
  it('is the game taking a leaving game’s outlet, while it is chosen to', () => {
    expect(handedOver(COMET, QUESTIONS, {})).toBe('Gorgar')
    expect(handedOver(COMET, QUESTIONS, { M0010: { kind: 'no_change' } })).toBeNull()
    expect(handedOver(EIGHT_BALL, QUESTIONS, {})).toBeNull()
  })
})

describe('outletsChosenByOthers', () => {
  it('is the outlets other games chose in this review, so no two choose the same', () => {
    const choices: Record<string, OutletChoice> = { M0010: { kind: 'outlet', plugId: 5 }, M0002: { kind: 'outlet', plugId: 3 } }
    expect(outletsChosenByOthers(QUESTIONS, choices, 'M0002')).toEqual(new Set([5]))
    expect(outletsChosenByOthers(QUESTIONS, {}, 'M0002')).toEqual(new Set())
  })
})

describe('notPluggedIn', () => {
  const [put] = outletSteps(QUESTIONS, {}, new Set(), STRIPS)

  it('is the games arriving on no outlet that no change put on one', () => {
    expect(notPluggedIn(QUESTIONS.arriving, null)).toEqual([{ assetId: 'M0010', name: 'Gorgar' }])
    expect(notPluggedIn(QUESTIONS.arriving, [{ ...put!, state: { kind: 'done' } }])).toEqual([])
  })

  it('counts a game whose change failed, or wasn’t tried, as on no outlet still', () => {
    expect(notPluggedIn(QUESTIONS.arriving, [{ ...put!, state: { kind: 'failed', why: 'x' } }])).toEqual([{ assetId: 'M0010', name: 'Gorgar' }])
    expect(notPluggedIn(QUESTIONS.arriving, [{ ...put!, state: { kind: 'not_tried' } }])).toEqual([{ assetId: 'M0010', name: 'Gorgar' }])
  })
})

describe('outlet changes after a save', () => {
  const [put, free] = outletSteps(QUESTIONS, {}, new Set(), STRIPS)
  const run = (...states: OutletRun['state'][]): OutletRun[] => states.map((state, i) => ({ ...(i % 2 ? free! : put!), state }))

  it('says what each change is', () => {
    expect(outletStepText(put!)).toBe('Row 1, outlet 1: Comet → Gorgar')
    expect(outletStepText({ ...put!, replacing: null })).toBe('Gorgar onto Row 1, outlet 1')
    expect(outletStepText(free!)).toBe('Free Eight Ball’s outlet, Row 2, outlet 1')
  })

  it('says how each went, and what to do when it didn’t', () => {
    expect(outletStateText({ kind: 'changing' })).toBe('Changing…')
    expect(outletStateText({ kind: 'done' })).toBe('Done')
    expect(outletStateText({ kind: 'failed', why: 'Lost track of it. Look at its strip.' })).toBe('Not done. Lost track of it. Look at its strip.')
    expect(outletStateText({ kind: 'not_tried' })).toBe('Not done. Change it from its strip.')
  })

  it('says which it is on, then that they are done, or how many before it stopped', () => {
    expect(outletRunHeadline(run({ kind: 'done' }, { kind: 'changing' }))).toEqual({ text: 'Changing outlet 2 of 2…', tone: 'normal' })
    expect(outletRunHeadline(run({ kind: 'waiting' }))).toEqual({ text: 'Changing the outlet…', tone: 'normal' })
    expect(outletRunHeadline(run({ kind: 'done' }))).toEqual({ text: 'Outlet changed.', tone: 'normal' })
    expect(outletRunHeadline(run({ kind: 'done' }, { kind: 'done' }))).toEqual({ text: 'Outlets changed.', tone: 'normal' })
    expect(outletRunHeadline(run({ kind: 'done' }, { kind: 'failed', why: 'x' }, { kind: 'not_tried' }))).toEqual({
      text: 'Changed 1 of 3 outlets.',
      tone: 'problem',
    })
  })

  it('is still changing while one waits or is being changed', () => {
    expect(stillChanging(run({ kind: 'done' }, { kind: 'waiting' }))).toBe(true)
    expect(stillChanging(run({ kind: 'changing' }))).toBe(true)
    expect(stillChanging(run({ kind: 'done' }, { kind: 'failed', why: 'x' }))).toBe(false)
    expect(stillChanging(null)).toBe(false)
  })
})
