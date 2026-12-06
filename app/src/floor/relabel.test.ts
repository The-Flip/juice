import { afterEach, describe, expect, it } from 'vitest'
import type { Relabel } from '@/api/schema'
import { untilRelabelEnds, useFloor } from '@/floor/store'

function relabel(fields: Partial<Relabel> = {}): Relabel {
  return {
    relabel_id: 'r1',
    kind: 'free',
    state: 'running',
    asset_id: 'M0001',
    name: 'Comet',
    plug_id: 1,
    shortened: false,
    started_at: '2026-12-06T10:00:00Z',
    started_by: 'dana@example.org',
    writes: [{ plug_id: 1, device_id: 'A', outlet: 1, before: 'Comet - M0001', after: 'Unused', action: 'unassign', phase: 'pending', error: null }],
    ...fields,
  }
}

afterEach(() => useFloor.getState().reset())

describe('the floor’s one change of outlets', () => {
  it('is held as the stream tells of it, and never goes back', () => {
    const floor = useFloor.getState()
    floor.takeRelabel(relabel({ state: 'done' }))
    floor.takeRelabel(relabel())
    expect(useFloor.getState().relabel).toEqual({ heard: 'live', relabel: relabel({ state: 'done' }) })
  })

  it('is lost when a new connection finds none running before it was heard to end', () => {
    useFloor.getState().takeRelabel(relabel())
    useFloor.getState().noRelabelRunning()
    expect(useFloor.getState().relabel).toEqual({ heard: 'lost', relabel: relabel() })
  })

  it('is kept as it ended when a new connection finds none running', () => {
    useFloor.getState().takeRelabel(relabel({ state: 'failed' }))
    useFloor.getState().noRelabelRunning()
    expect(useFloor.getState().relabel?.heard).toBe('live')
  })

  it('is put away when dismissed', () => {
    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    useFloor.getState().dismissRelabel()
    expect(useFloor.getState().relabel).toBeNull()
  })
})

describe('untilRelabelEnds', () => {
  it('resolves with the change once the stream says it ended', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds('r1')
    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    await expect(ended).resolves.toEqual({ heard: 'live', relabel: relabel({ state: 'done' }) })
  })

  it('resolves at once with a change already heard to end', async () => {
    useFloor.getState().takeRelabel(relabel({ state: 'failed' }))
    await expect(untilRelabelEnds('r1')).resolves.toMatchObject({ relabel: { state: 'failed' } })
  })

  it('resolves as lost when track of it is lost', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds('r1')
    useFloor.getState().noRelabelRunning()
    await expect(ended).resolves.toMatchObject({ heard: 'lost' })
  })

  it('resolves as lost when another change takes its place unheard', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds('r1')
    useFloor.getState().takeRelabel(relabel({ relabel_id: 'r2' }))
    await expect(ended).resolves.toEqual({ heard: 'lost', relabel: relabel() })
  })
})
