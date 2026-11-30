import { describe, expect, it } from 'vitest'
import type { Me } from '@/api/schema'
import { sessionFrom, signInHref, signOutHref, staysRemembered } from './session'

describe('sessionFrom', () => {
  it('is a visitor when anonymous and never signed in here', () => {
    expect(sessionFrom({ audience: 'anonymous', capabilities: [] }, false)).toEqual({ kind: 'visitor' })
  })

  it('has ended when anonymous but this browser was signed in', () => {
    expect(sessionFrom({ audience: 'anonymous', capabilities: [] }, true)).toEqual({ kind: 'ended' })
  })

  it('is signed in with power control', () => {
    const me: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'd@x' }
    expect(sessionFrom(me, false)).toEqual({ kind: 'signed_in', name: 'Dana', actor: 'd@x', canControlPower: true })
  })

  it('is signed in without power control', () => {
    const me: Me = { audience: 'authenticated', capabilities: [], name: 'Sam', email: 's@x' }
    expect(sessionFrom(me, true)).toEqual({ kind: 'signed_in', name: 'Sam', actor: 's@x', canControlPower: false })
  })

  it('is known by name in commands when the server has no email for them', () => {
    const me: Me = { audience: 'control_power', capabilities: ['control_power'], name: 'Dana' }
    expect(sessionFrom(me, false)).toEqual({ kind: 'signed_in', name: 'Dana', actor: 'Dana', canControlPower: true })
  })

  it('still says signed in when the server knows no name', () => {
    const me: Me = { audience: 'control_power', capabilities: ['control_power'], name: '', email: '' }
    expect(sessionFrom(me, false)).toEqual({ kind: 'signed_in', name: 'Signed in', actor: null, canControlPower: true })
  })
})

describe('staysRemembered', () => {
  it('remembers a signed-in browser, and keeps remembering after the session ends', () => {
    expect(staysRemembered({ kind: 'signed_in', name: 'Dana', actor: 'd@x', canControlPower: true })).toBe(true)
    expect(staysRemembered({ kind: 'ended' })).toBe(true)
  })

  it('forgets once the server says visitor', () => {
    expect(staysRemembered({ kind: 'visitor' })).toBe(false)
  })
})

describe('sign-in and sign-out links', () => {
  it('come back to the page they were followed from', () => {
    expect(signInHref('/app/m/M0021')).toBe('/login?next=%2Fapp%2Fm%2FM0021')
    expect(signOutHref('/app/')).toBe('/logout?next=%2Fapp%2F')
  })

  it('keep the query string', () => {
    expect(signInHref('/app/machines?by=location')).toBe('/login?next=%2Fapp%2Fmachines%3Fby%3Dlocation')
  })
})
