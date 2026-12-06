import { afterEach, describe, expect, it } from 'vitest'
import type { Relabel } from '@/api/schema'
import { dismissSeenRelabel, untilRelabelEnds, useFloor } from '@/floor/store'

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

describe('late word of an older change', () => {
  const newer = relabel({ relabel_id: 'r2', started_at: '2026-12-06T10:05:00Z', state: 'done' })

  it('is ignored after the newer change was dismissed too', () => {
    useFloor.getState().takeRelabel(newer)
    useFloor.getState().dismissRelabel()
    useFloor.getState().takeRelabel(relabel())
    expect(useFloor.getState().relabel).toBeNull()
  })

  it('is waited on no longer after the newer change was dismissed', async () => {
    useFloor.getState().takeRelabel(newer)
    useFloor.getState().dismissRelabel()
    await expect(untilRelabelEnds(relabel())).resolves.toEqual({ heard: 'lost', relabel: relabel() })
  })
})

describe('how a floor map step went', () => {
  it('is kept for each change, so a late one can’t overwrite a newer one’s', () => {
    const floor = useFloor.getState()
    floor.setRelabelMap('r2', { kind: 'failed', why: 'x' })
    floor.setRelabelMap('r1', { kind: 'saved' })
    expect(useFloor.getState().relabelMaps['r2']).toEqual({ kind: 'failed', why: 'x' })
  })

  it('goes with its change when that is dismissed', () => {
    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    useFloor.getState().setRelabelMap('r1', { kind: 'saved' })
    useFloor.getState().dismissRelabel()
    expect(useFloor.getState().relabelMaps).toEqual({})
  })
})

describe('untilRelabelEnds', () => {
  it('resolves as lost when a newer change is already held: this one ended unheard', async () => {
    useFloor.getState().takeRelabel(relabel({ relabel_id: 'r2', started_at: '2026-12-06T10:05:00Z', state: 'done' }))
    await expect(untilRelabelEnds(relabel())).resolves.toEqual({ heard: 'lost', relabel: relabel() })
  })

  it('resolves with the change once the stream says it ended', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds(relabel())
    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    await expect(ended).resolves.toEqual({ heard: 'live', relabel: relabel({ state: 'done' }) })
  })

  it('resolves at once with a change already heard to end', async () => {
    useFloor.getState().takeRelabel(relabel({ state: 'failed' }))
    await expect(untilRelabelEnds(relabel())).resolves.toMatchObject({ relabel: { state: 'failed' } })
  })

  it('resolves as lost when track of it is lost', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds(relabel())
    useFloor.getState().noRelabelRunning()
    await expect(ended).resolves.toMatchObject({ heard: 'lost' })
  })

  it('resolves as lost when another change takes its place unheard', async () => {
    useFloor.getState().takeRelabel(relabel())
    const ended = untilRelabelEnds(relabel())
    useFloor.getState().takeRelabel(relabel({ relabel_id: 'r2' }))
    await expect(ended).resolves.toEqual({ heard: 'lost', relabel: relabel() })
  })
})

describe('dismissSeenRelabel', () => {
  it('puts away a change that ended, once its sheet has shown how', () => {
    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    dismissSeenRelabel('r1')
    expect(useFloor.getState().relabel).toBeNull()
  })

  it('keeps one still running, one with its floor map step still to say, and another change', () => {
    useFloor.getState().takeRelabel(relabel())
    dismissSeenRelabel('r1')
    expect(useFloor.getState().relabel).not.toBeNull()

    useFloor.getState().takeRelabel(relabel({ state: 'done' }))
    useFloor.getState().setRelabelMap('r1', { kind: 'saving' })
    dismissSeenRelabel('r1')
    expect(useFloor.getState().relabel).not.toBeNull()

    dismissSeenRelabel('r9')
    expect(useFloor.getState().relabel).not.toBeNull()
  })
})
