import type { ReactNode } from 'react'
import { ApiError } from '@/api/client'
import type { Machine, PowerEvent } from '@/api/schema'
import { Header } from '@/components/Header'
import { LoadError } from '@/components/LoadError'
import { ActionsPanel } from '@/components/MachineActions'
import { MachineRow } from '@/components/MachineRow'
import { SearchField, SearchResults } from '@/components/MachineSearch'
import { MachineStatus } from '@/components/MachineStatus'
import { RecentList, Recently } from '@/components/RecentEvents'
import { NotLiveBanner } from '@/components/NotLiveBanner'
import { StatusChip } from '@/components/StatusChip'
import { SessionEndedBanner } from '@/components/SessionEndedBanner'
import { recentEntries, recentLoadProblem } from '@/domain/events'
import { commandLine, hasEnded, refusalText, type Kind, type Phase, type TrackedCommand } from '@/domain/commands'
import { STATUSES, type Status } from '@/domain/status'
import { useNow } from '@/lib/useNow'

/**
 * `/_states`, development only: every component in every state, side by side,
 * so a visual change to any of them shows up in the screenshots without
 * arranging that state on a live server.
 */
export function States() {
  const now = useNow()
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
          <Header session={{ kind: 'signed_in', name: 'Dana', actor: 'dana@example.org', canControlPower: true }} {...links} />
        </Example>
        <Example label="session ended">
          <Header session={{ kind: 'ended' }} {...links} />
          <SessionEndedBanner signInHref="/login" />
        </Example>
      </Section>
      <Section title="Not live">
        <Example label="the stream is down">
          <NotLiveBanner down />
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
      <Section title="Machine search">
        <Example label="searched, two of five match">
          <div className="py-3">
            <SearchField query="mars" onChange={ignore} onClear={ignore} onSubmit={ignore} />
            <SearchResults
              query="mars"
              matching={[
                example({ asset_id: 'M0011', name: 'Attack From Mars', status: 'playing', activity: 'playing' }),
                example({ asset_id: 'M0006', name: 'Revenge From Mars' }),
              ]}
              total={5}
              onClear={ignore}
            />
          </div>
        </Example>
        <Example label="nothing matches a long search">
          <div className="py-3">
            <SearchField query="medieval madness royal edition" onChange={ignore} onClear={ignore} onSubmit={ignore} />
            <SearchResults query="medieval madness royal edition" matching={[]} total={31} onClear={ignore} />
          </div>
        </Example>
        <Example label="empty field">
          <div className="py-3">
            <SearchField query="" onChange={ignore} onClear={ignore} onSubmit={ignore} />
          </div>
        </Example>
      </Section>
      <Section title="Machine status">
        {STATUSES.map((status) => (
          <Example key={status} label={`${status}, not live (as of)`}>
            <MachineStatus machine={statusExamples(now)[status]} now={now} asOf={now} />
          </Example>
        ))}
        <Example label="attract, live (no “as of”)">
          <MachineStatus machine={statusExamples(now).attract} now={now} asOf={null} />
        </Example>
        <Example label="powered, uncalibrated">
          <MachineStatus
            machine={example({
              status: 'powered',
              activity: null,
              activity_unknown_because: 'uncalibrated',
              status_since: minutesAgo(now, 75),
            })}
            now={now}
            asOf={now}
          />
        </Example>
        <Example label="locked off, a day off">
          <MachineStatus
            machine={example({ status: 'off', activity: null, relay: 'off', draw_watts: 0, lock_mode: 'off', status_since: minutesAgo(now, 60 * 26) })}
            now={now}
            asOf={now}
          />
        </Example>
      </Section>
      <Section title="Machine actions">
        <ActionsExample label="on, nothing under way">
          <ActionsPanel machine={example({})} actions={buttons({ turn_on: false })} line={null} sending={false} onPress={ignore} />
        </ActionsExample>
        <ActionsExample label="off, nothing under way">
          <ActionsPanel
            machine={example({ status: 'off', relay: 'off' })}
            actions={buttons({ turn_off: false, reboot: false })}
            line={null}
            sending={false}
            onPress={ignore}
          />
        </ActionsExample>
        {COMMAND_EXAMPLES.map(([label, phase, over]) => (
          <ActionsExample key={label} label={label}>
            <ActionsPanel
              machine={example({})}
              actions={hasEnded(phase) ? buttons({ turn_on: false }) : busy}
              line={commandLine(trackedExample(phase, over), 'dana@example.org')}
              sending={false}
              onPress={ignore}
            />
          </ActionsExample>
        ))}
        <ActionsExample label="refused: someone else holds it">
          <ActionsPanel
            machine={example({})}
            actions={buttons({ turn_on: false })}
            line={{
              tone: 'problem',
              text: refusalText(
                new ApiError(409, 'command_in_flight', 'busy', {
                  command: { command_id: 'c9', kind: 'reboot', phase: 'dispatching', actor: 'sam@example.org', attempt: 1 },
                }),
                'turn_off',
              ),
            }}
            sending={false}
            onPress={ignore}
          />
        </ActionsExample>
        <ActionsExample label="refused: the collector is offline">
          <ActionsPanel
            machine={example({})}
            actions={buttons({ turn_on: false })}
            line={{
              tone: 'problem',
              text: refusalText(
                new ApiError(409, 'not_controllable', 'the collector is offline: no tap is connected, so nothing can be switched'),
                'turn_off',
              ),
            }}
            sending={false}
            onPress={ignore}
          />
        </ActionsExample>
        <ActionsExample label="no answer from juice">
          <ActionsPanel
            machine={example({})}
            actions={buttons({ turn_on: false })}
            line={{ tone: 'problem', text: refusalText(new TypeError('Failed to fetch'), 'turn_off') }}
            sending={false}
            onPress={ignore}
          />
        </ActionsExample>
        <ActionsExample label="locked on, locked off">
          <ActionsPanel machine={example({})} actions={{ kind: 'locked', mode: 'on' }} line={null} sending={false} onPress={ignore} />
          <ActionsPanel machine={example({})} actions={{ kind: 'locked', mode: 'off' }} line={null} sending={false} onPress={ignore} />
        </ActionsExample>
        <ActionsExample label="signed in without power control">
          <ActionsPanel machine={example({})} actions={{ kind: 'not_allowed' }} line={null} sending={false} onPress={ignore} />
        </ActionsExample>
      </Section>
      <Section title="Recently">
        <Example label="every kind of entry, across two lists of at most five">
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(0, 5), 'dana@example.org')} now={now} />
          </Recently>
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(5), 'dana@example.org')} now={now} />
          </Recently>
        </Example>
        <Example label="nothing yet, loading, couldn’t load">
          <Recently>
            <RecentList entries={[]} now={now} />
          </Recently>
          <Recently>Loading…</Recently>
          <Recently>{recentLoadProblem(new TypeError('Failed to fetch'))}</Recently>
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

function buttons(off: Partial<Record<Kind, false>>) {
  return { kind: 'buttons', enabled: { turn_on: true, turn_off: true, reboot: true, ...off } } as const
}

const busy = { kind: 'buttons', enabled: { turn_on: false, turn_off: false, reboot: false } } as const

/** A command in each phase worth seeing, with what makes that example. */
const COMMAND_EXAMPLES: [string, Phase, Partial<TrackedCommand>][] = [
  ['turning off', 'dispatching', {}],
  ['retrying', 'retrying', { attempt: 3 }],
  ['waiting for the outlet', 'awaiting_relay', {}],
  ['confirmed', 'confirmed', {}],
  ['failed', 'failed', { error: 'strip did not answer (after 6 attempts)' }],
  ['timed out', 'timed_out', {}],
  ['someone else rebooting', 'dispatching', { kind: 'reboot', actor: 'sam@example.org' }],
  ['someone else’s failed', 'failed', { actor: 'sam@example.org', error: 'strip did not answer (after 6 attempts)' }],
  ['lost track (no word past the timeout)', 'lost', {}],
]

function trackedExample(phase: Phase, over: Partial<TrackedCommand>): TrackedCommand {
  return { command_id: 'c1', kind: 'turn_off', phase, attempt: 1, actor: 'dana@example.org', error: null, heardAt: 0, ...over }
}

/** One of each kind of audit-log entry, newest first, as the server would send them. */
function eventExamples(now: number): PowerEvent[] {
  const rows: Partial<PowerEvent>[] = [
    { actor: 'dana@example.org', action: 'turn_on' },
    { source: 'reboot', action: 'turn_on' },
    { source: 'reboot', action: 'turn_off' },
    { result: 'error', error: 'strip did not answer (after 6 attempts)' },
    { source: 'all_on', action: 'turn_on', actor: 'opener@example.org' },
    { source: 'all_off', result: 'refused', error: 'machine is shutdown-locked' },
    { source: 'reboot', action: 'turn_on', result: 'refused', error: 'machine was locked during reboot' },
    { source: 'reboot', action: 'turn_off' },
    { action: 'report', source: 'flipfix', actor: 'system', error: 'FlipFix: filed unplayable report #12' },
    { source: 'overload', actor: 'system', error: '812W sustained vs 140W baseline' },
    { source: 'reboot', action: 'turn_off', result: 'error', error: 'strip did not answer' },
  ]
  const ago = [2, 40, 40, 75, 60 * 6, 60 * 30, 60 * 50, 60 * 50, 60 * 24 * 9, 60 * 24 * 9, 60 * 24 * 400]
  return rows.map((row, i) => ({
    event_id: 100 - i,
    ts: minutesAgo(now, ago[i] ?? 0),
    action: 'turn_off',
    source: 'individual',
    result: 'ok',
    actor: 'sam@example.org',
    error: null,
    operation_id: null,
    machine: { name: 'Example', asset_id: 'M0000' },
    plug_id: 1,
    ...row,
  }))
}

function minutesAgo(now: number, minutes: number): string {
  return new Date(now - minutes * 60_000).toISOString()
}

/** One machine in each status, as the server would send it, for twelve minutes. */
function statusExamples(now: number): Record<Status, Machine> {
  const since = minutesAgo(now, 12)
  return {
    unreachable: example({
      status: 'unreachable',
      activity: null,
      activity_unknown_because: 'unreachable',
      relay: null,
      draw_watts: null,
      status_since: since,
    }),
    off: example({ status: 'off', activity: null, activity_unknown_because: 'not_drawing', relay: 'off', draw_watts: 0, status_since: since }),
    no_draw: example({ status: 'no_draw', activity: null, activity_unknown_because: 'not_drawing', draw_watts: 0, status_since: since }),
    powered: example({ status: 'powered', activity: null, activity_unknown_because: 'unmetered', draw_watts: null, status_since: since }),
    attract: example({ status: 'attract', activity: 'attract', draw_watts: 112, status_since: since }),
    playing: example({ status: 'playing', activity: 'playing', draw_watts: 140, status_since: since }),
    abandoned: example({ status: 'abandoned', activity: 'abandoned', draw_watts: 138, status_since: since }),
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

/** Room above the buttons for what the command is doing, which sits over it. */
function ActionsExample({ label, children }: { label: string; children: ReactNode }) {
  return (
    <Example label={label}>
      <div className="p-2 pt-20">{children}</div>
    </Example>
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
