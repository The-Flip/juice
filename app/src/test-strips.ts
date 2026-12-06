// Strips and places for domain tests: an outlet, one with a game on it, a
// strip of them, and a game's place on the map.
import type { Outlet, Place, Strip } from '@/api/schema'

export function outlet(plugId: number, n: number | null, fields: Partial<Outlet> = {}): Outlet {
  return {
    plug_id: plugId,
    alias: 'Unused',
    status: 'off',
    relay: 'off',
    draw_watts: 0,
    status_since: null,
    has_emeter: true,
    machine: null,
    device_id: 'D',
    outlet: n,
    ...fields,
  }
}

export function withGame(plugId: number, n: number, assetId: string, name: string): Outlet {
  return outlet(plugId, n, { alias: `${name} - ${assetId}`, machine: { asset_id: assetId, name }, status: 'powered', relay: 'on' })
}

export function strip(deviceId: string, name: string, outlets: Outlet[], fields: Partial<Strip> = {}): Strip {
  return {
    device_id: deviceId,
    name,
    named: true,
    kasa_name: null,
    status: 'reachable',
    since: null,
    circuit_id: null,
    sort_order: null,
    draw_watts: 0,
    unmeasured_outlets: 0,
    outlets: outlets.map((each) => ({ ...each, device_id: deviceId })),
    ...fields,
  }
}

export function place(assetId: string, name: string, column: number, row: number): Place {
  return { asset_id: assetId, name, short_name: null, column, row }
}
