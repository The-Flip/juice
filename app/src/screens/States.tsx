import type { ReactNode } from 'react'
import { ApiError } from '@/api/client'
import type { Machine } from '@/api/schema'
import { Header } from '@/components/Header'
import { LoadError } from '@/components/LoadError'
import { MachineRow } from '@/components/MachineRow'
import { StatusChip } from '@/components/StatusChip'
import { SessionEndedBanner } from '@/components/SessionEndedBanner'
import { STATUSES } from '@/domain/status'

/**
 * `/_states`, development only: every component in every state, side by side,
 * so a visual change to any of them shows up in the screenshots without
 * arranging that state on a live server.
 */
export function States() {
  const ignore = () => {}
  const links = { signInHref: '/login', signOutHref: '/logout', onSignOut: ignore }
  return (
    <main className="space-y-8 px-4 py-6">
      <h1 className="text-2xl font-semibold">States</h1>
      <Section title="Header">
        <Example label="loading, or /me failed">
          <Header session={undefined} {...links} />
        </Example>
        <Example label="visitor">
          <Header session={{ kind: 'visitor' }} {...links} />
        </Example>
        <Example label="signed in">
          <Header session={{ kind: 'signed_in', name: 'Dana', canControlPower: true }} {...links} />
        </Example>
        <Example label="session ended">
          <Header session={{ kind: 'ended' }} {...links} />
          <SessionEndedBanner signInHref="/login" />
        </Example>
      </Section>
      <Section title="Status">
        <Example label="every status">
          <ul className="space-y-2 p-3">
            {STATUSES.map((status) => (
              <li key={status}>
                <StatusChip status={status} />
              </li>
            ))}
          </ul>
        </Example>
      </Section>
      <Section title="Machine row">
        <Example label="plain, long name, locked off, locked on, long name and locked">
          <ul className="divide-y">
            <MachineRow machine={example({ name: 'Godzilla' })} />
            <MachineRow
              machine={example({ name: 'The Getaway: High Speed II (Limited Edition, Left Bank)', status: 'abandoned', activity: 'abandoned' })}
            />
            <MachineRow machine={example({ name: 'Medieval Madness', status: 'off', activity: null, relay: 'off', lock_mode: 'off' })} />
            <MachineRow machine={example({ name: 'Twilight Zone', lock_mode: 'on' })} />
            <MachineRow
              machine={example({ name: 'Medieval Madness (Limited Edition, Royal Edition)', lock_mode: 'on' })}
            />
          </ul>
        </Example>
      </Section>
      <Section title="Load error">
        <Example label="network">
          <LoadError error={new TypeError('Failed to fetch')} retrying={false} />
        </Example>
        <Example label="retrying">
          <LoadError error={new TypeError('Failed to fetch')} retrying />
        </Example>
        <Example label="server error">
          <LoadError error={new ApiError(500, 'internal', 'database is locked')} retrying={false} />
        </Example>
      </Section>
    </main>
  )
}

function example(fields: Partial<Machine>): Machine {
  return {
    asset_id: 'M0000',
    name: 'Example',
    year: null,
    status: 'attract',
    activity: 'attract',
    activity_unknown_because: null,
    relay: 'on',
    draw_watts: 50,
    status_since: null,
    lock_mode: null,
    pending_command: null,
    ...fields,
  }
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="space-y-4">
      <h2 className="text-xl font-semibold">{title}</h2>
      {children}
    </section>
  )
}

function Example({ label, children }: { label: string; children: ReactNode }) {
  return (
    <figure className="space-y-1">
      <figcaption className="text-sm text-muted-foreground">{label}</figcaption>
      <div className="rounded-md border">{children}</div>
    </figure>
  )
}
