import type { ReactNode } from 'react'
import { ApiError } from '@/api/client'
import type { BulkOperation, FloorMap as Layout, LabelWrite, OperationPlan, Outlet, PowerEvent, Relabel, Strip } from '@/api/schema'
import type { Game } from '@/domain/games'
import { FloorMap } from '@/components/FloorMap'
import { GameSheetBody } from '@/components/GameSheet'
import { Sheet } from '@/components/ui/sheet'
import { Header } from '@/components/Header'
import { LoadError } from '@/components/LoadError'
import { ActionsPanel } from '@/components/GameActions'
import { OutletPanel } from '@/components/OutletActions'
import { ChangeStatus, ConfirmChangeView, MoveList, NameOutlet, OpenOutlets, OutletLabelPanel, PutList, RelabelLineView, type Asked } from '@/components/OutletChanges'
import { LooseEnds } from '@/components/LooseEnds'
import { AfterSave, OutletQuestionsAsked } from '@/components/SaveOutlets'
import { GameRow } from '@/components/GameRow'
import { SearchField, SearchResults, SortMenu } from '@/components/GameSearch'
import { GameStatus } from '@/components/GameStatus'
import { OutletContents, OutletRow, OutletSquares, StripThumb } from '@/components/StripParts'
import { StripsMap } from '@/components/StripsMap'
import { OpenAndClosePanel, PlanDetails } from '@/components/OpenAndClose'
import { RecentList, Recently } from '@/components/RecentEvents'
import { NotLiveBanner } from '@/components/NotLiveBanner'
import { StatusChip } from '@/components/StatusChip'
import { SessionEndedBanner } from '@/components/SessionEndedBanner'
import { recentEntries, recentLoadProblem } from '@/domain/events'
import { planText, startRefusalText, type HeardOperation, type OpenAndClose, type StopButton } from '@/domain/operations'
import { lockRefusalText } from '@/domain/locks'
import type { Change, HeardRelabel, LabelActions, MapLine } from '@/domain/relabels'
import type { LooseEnd } from '@/domain/looseEnds'
import type { OutletChoices, OutletQuestions, OutletRun, OutletState } from '@/domain/floorOutlets'
import { commandLine, hasEnded, refusalText, type Kind, type Line, type OutletActions, type Phase, type TrackedCommand } from '@/domain/commands'
import { STATUSES, statusLabel, type Status } from '@/domain/status'
import { floorTiles, type Tile } from '@/domain/floorMap'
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
      <Section title="Floor map">
        <Example label="every status, Off locked off and Powered locked on; not monitored; a long name, shortened in the middle; a game nobody has named; an empty row at half height">
          <FloorMap layout={MAP_EXAMPLE} tiles={floorTiles(MAP_EXAMPLE, MAP_GAMES)} open={null} clearance={null} onOpen={ignore} />
        </Example>
        <Example label="one game open: outlined">
          <FloorMap layout={MAP_EXAMPLE} tiles={floorTiles(MAP_EXAMPLE, MAP_GAMES)} open="M0028" clearance={null} onOpen={ignore} />
        </Example>
      </Section>
      <Section title="Game sheet">
        <Example label="signed in: strip and outlet">
          <SheetExample
            tile={{
              kind: 'monitored',
              place: MAP_PLACE,
              game: example({ name: 'Godzilla (Premium)', status: 'playing', activity: 'playing', status_since: minutesAgo(now, 12), strip: 'Strip 4', outlet: 3 }),
            }}
          />
        </Example>
        <Example label="a visitor: no strip or outlet">
          <SheetExample
            tile={{ kind: 'monitored', place: MAP_PLACE, game: example({ name: 'Comet', status: 'abandoned', activity: 'abandoned', status_since: minutesAgo(now, 40) }) }}
          />
        </Example>
        <Example label="a long name, locked off, signed in">
          <SheetExample
            tile={{
              kind: 'monitored',
              place: MAP_PLACE,
              game: example({
                name: 'Indiana Jones: The Pinball Adventure (Williams, 1993)',
                status: 'off',
                activity: null,
                relay: 'off',
                draw_watts: 0,
                lock_mode: 'off',
                lock_message: 'Waiting on a new playfield glass',
                locked_by: 'lee@example.org',
                locked_since: minutesAgo(now, 60 * 26),
                status_since: minutesAgo(now, 60 * 26),
                strip: 'Strip 2',
                outlet: 6,
              }),
            }}
          />
        </Example>
        <Example label="not monitored by juice">
          <SheetExample tile={{ kind: 'not_monitored', place: { ...MAP_PLACE, name: 'The Sports Zone' } }} />
        </Example>
      </Section>
      <Section title="Strips">
        <Example label="the map: each strip a line through its games, outlet 1 first; a plug has no line; games on no strip dashed">
          <StripsMap layout={MAP_EXAMPLE} strips={STRIP_EXAMPLES} />
        </Example>
        <Example label="the map on a strip’s page: its games dark and numbered by outlet, the rest faded">
          <StripsMap layout={MAP_EXAMPLE} strips={STRIP_EXAMPLES} focus={STRIP_EXAMPLES[1]} />
        </Example>
        <Example label="a row’s pieces: where the strip is, and its outlets (dashed: no game)">
          <div className="flex items-center gap-4 p-3">
            <StripThumb layout={MAP_EXAMPLE} strip={STRIP_EXAMPLES[1]!} />
            <OutletSquares strip={STRIP_EXAMPLES[1]!} />
          </div>
        </Example>
        <Example label="outlets: a game in each status’s colour; no game, a spare’s label and a meaningful one; unreachable; a plug, not metered">
          <ul className="divide-y">
            {OUTLET_EXAMPLES.map((outlet) => (
              <li key={outlet.plug_id}>
                <OutletRow outlet={outlet} onOpen={ignore} />
              </li>
            ))}
          </ul>
        </Example>
        {OUTLET_SHEET_EXAMPLES.map(([label, actions, line]) => (
          <Example key={label} label={`an outlet with no game, in its sheet: ${label}`}>
            <div className="relative flex max-w-md flex-col gap-3 rounded-t-lg border border-b-0 p-4">
              <Sheet open>
                <OutletContents outlet={OUTLET_EXAMPLES[OUTLET_EXAMPLES.length - 3]!} />
                <OutletPanel actions={actions} line={line} sending={false} onPress={ignore} />
              </Sheet>
            </div>
          </Example>
        ))}
      </Section>
      <Section title="Outlet changes">
        {LABEL_PANEL_EXAMPLES.map(([label, outlet, actions]) => (
          <Example key={label} label={`this outlet, in its sheet: ${label}`}>
            <div className="p-4 pt-0">
              <OutletLabelPanel outlet={outlet} actions={actions} openOutlets={4} onStep={ignore} />
            </div>
          </Example>
        ))}
        <Example label="move to: the open outlets juice can reach, by strip">
          <SheetBox>
            <MoveList step={{ assetId: 'M0028', name: 'Indiana Jones: The Pinball Adventure' }} strips={CHANGE_STRIPS} map={CHANGE_MAP} onBack={ignore} onChoose={ignore} />
          </SheetBox>
        </Example>
        <Example label="put a game on an open outlet: on no outlet, then on one">
          <SheetBox>
            <PutList outlet={CHANGE_STRIPS[0]!.outlets[1]!} strips={CHANGE_STRIPS} map={CHANGE_MAP} mapError={null} onBack={ignore} onChoose={ignore} />
          </SheetBox>
        </Example>
        <Example label="name an outlet with no game: from what its label says">
          <SheetBox>
            <NameOutlet outlet={CHANGE_STRIPS[0]!.outlets[2]!} strips={CHANGE_STRIPS} onBack={ignore} onNext={ignore} />
          </SheetBox>
        </Example>
        {CONFIRM_EXAMPLES.map(([label, change, asked, refusal]) => (
          <Example key={label} label={`the question: ${label}`}>
            <SheetBox>
              <ConfirmChangeView
                change={change}
                strips={CHANGE_STRIPS}
                relay="on"
                asked={asked}
                sending={false}
                refusal={refusal}
                onBack={ignore}
                onRetry={ignore}
                onSend={ignore}
              />
            </SheetBox>
          </Example>
        ))}
        {sentExamples().map(([label, heard]) => (
          <Example key={label} label={`sent: ${label}`}>
            <SheetBox>
              <ChangeStatus heard={heard} me="dana@example.org" strips={CHANGE_STRIPS} />
            </SheetBox>
          </Example>
        ))}
        {sentExamples()
          .slice(0, 3)
          .map(([label, heard]) => (
            <Example key={label} label={`on a strip’s page: ${label}`}>
              <div className="p-3 pb-0">
                <RelabelLineView heard={heard} mapLine={null} me="sam@example.org" strips={CHANGE_STRIPS} onDismiss={ignore} />
              </div>
            </Example>
          ))}
        {MAP_LINE_EXAMPLES.map(([label, line]) => (
          <Example key={label} label={`on a strip’s page, taken off the floor map too: ${label}`}>
            <div className="p-3 pb-0">
              <RelabelLineView heard={sentExamples()[1]![1]} mapLine={line} me="dana@example.org" strips={CHANGE_STRIPS} onDismiss={ignore} />
            </div>
          </Example>
        ))}
      </Section>
      <Section title="From the floor map to the outlets">
        <Example label="plug in: the open outlets, the strip whose games stand nearest first">
          <div className="p-4 pt-0">
            <OpenOutlets
              groups={[
                { strip: CHANGE_STRIPS[1]!, outlets: CHANGE_STRIPS[1]!.outlets.filter((each) => !each.machine), near: 'Indiana Jones: The Pinball Adventure' },
                { strip: CHANGE_STRIPS[0]!, outlets: CHANGE_STRIPS[0]!.outlets.filter((each) => !each.machine), near: null },
              ]}
              onChoose={ignore}
            />
          </div>
        </Example>
        <Example label="plug in: no open outlet juice can reach">
          <div className="p-4 pt-0">
            <OpenOutlets groups={[]} onChoose={ignore} />
          </div>
        </Example>
        <Example label="loose ends on Outlets, opened, for someone who can change outlets">
          <div className="py-3">
            <LooseEnds ends={LOOSE_ENDS} canChange startOpen />
          </div>
        </Example>
        <Example label="loose ends on Outlets, for someone who can’t">
          <div className="py-3">
            <LooseEnds ends={LOOSE_ENDS} canChange={false} startOpen />
          </div>
        </Example>
        {REVIEW_EXAMPLES.map(([label, choices, keep]) => (
          <Example key={label} label={`the editor’s Review, its outlets: ${label}`}>
            <div className="py-3">
              <OutletQuestionsAsked
                questions={REVIEW_QUESTIONS}
                choices={choices}
                keep={keep}
                strips={CHANGE_STRIPS}
                disabled={false}
                onChoose={() => {}}
                onKeep={() => {}}
                onAnother={() => {}}
              />
            </div>
          </Example>
        ))}
        {AFTER_SAVE_EXAMPLES.map(([label, run]) => (
          <Example key={label} label={`the editor after a save: ${label}`}>
            <div className="py-3">
              <AfterSave said="Saved. 3 changes on the map for everyone." run={run} plugIn={[{ assetId: 'M0011', name: 'The Incredible Hulk' }]} onDone={() => {}} />
            </div>
          </Example>
        ))}
      </Section>
      <Section title="Game row">
        <Example label="plain, long name, locked off, locked on, long name and locked">
          <ul className="divide-y">
            <GameRow game={example({ name: 'Godzilla' })} />
            <GameRow
              game={example({ name: 'The Getaway: High Speed II (Limited Edition, Left Bank)', status: 'abandoned', activity: 'abandoned' })}
            />
            <GameRow game={example({ name: 'Medieval Madness', status: 'off', activity: null, relay: 'off', lock_mode: 'off' })} />
            <GameRow game={example({ name: 'Twilight Zone', lock_mode: 'on' })} />
            <GameRow
              game={example({ name: 'Medieval Madness (Limited Edition, Royal Edition)', lock_mode: 'on' })}
            />
          </ul>
        </Example>
      </Section>
      <Section title="Game search">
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
              sort="name"
              onSort={ignore}
              onClear={ignore}
            />
          </div>
        </Example>
        <Example label="sorted by status, the menu open">
          {/* Room below for the menu, which opens over the list. */}
          <div className="flex min-h-56 items-start justify-between gap-3 px-4 py-3">
            <span className="text-muted-foreground">31 games</span>
            <SortMenu sort="status" onSort={ignore} open />
          </div>
        </Example>
        <Example label="nothing matches a long search">
          <div className="py-3">
            <SearchField query="medieval madness royal edition" onChange={ignore} onClear={ignore} onSubmit={ignore} />
            <SearchResults
              query="medieval madness royal edition"
              matching={[]}
              total={31}
              sort="name"
              onSort={ignore}
              onClear={ignore}
            />
          </div>
        </Example>
        <Example label="empty field">
          <div className="py-3">
            <SearchField query="" onChange={ignore} onClear={ignore} onSubmit={ignore} />
          </div>
        </Example>
      </Section>
      <Section title="Game status">
        {STATUSES.map((status) => (
          <Example key={status} label={`${status}, not live (as of)`}>
            <GameStatus game={statusExamples(now)[status]} now={now} asOf={now} />
          </Example>
        ))}
        <Example label="attract, live (no “as of”)">
          <GameStatus game={statusExamples(now).attract} now={now} asOf={null} />
        </Example>
        <Example label="powered, uncalibrated">
          <GameStatus
            game={example({
              status: 'powered',
              activity: null,
              activity_unknown_because: 'uncalibrated',
              status_since: minutesAgo(now, 75),
            })}
            now={now}
            asOf={now}
          />
        </Example>
        <Example label="locked off by someone, with the longest message">
          <GameStatus
            game={example({
              status: 'off',
              activity: null,
              relay: 'off',
              draw_watts: 0,
              lock_mode: 'off',
              lock_message: // Near the 200 juice keeps.
              'Left flipper coil burnt out and the replacement is on order. Please don’t turn it on until it’s fitted: it blows the playfield fuse. Ask Dana or Lee at the front desk if you need it for an event.',
              locked_by: 'lee@example.org',
              locked_since: minutesAgo(now, 60 * 26),
              status_since: minutesAgo(now, 60 * 26),
            })}
            now={now}
            asOf={now}
          />
        </Example>
        <Example label="locked on, to a visitor: no who, no message">
          <GameStatus
            game={example({ lock_mode: 'on', locked_since: minutesAgo(now, 5) })}
            now={now}
            asOf={now}
          />
        </Example>
        <Example label="locked off by juice, after an overload">
          <GameStatus
            game={example({
              status: 'off',
              activity: null,
              relay: 'off',
              draw_watts: 0,
              lock_mode: 'off',
              lock_message: 'Drew too much power: 812 W sustained against a 140 W baseline',
              locked_by: 'system',
              locked_since: minutesAgo(now, 3),
              status_since: minutesAgo(now, 3),
            })}
            now={now}
            asOf={now}
          />
        </Example>
      </Section>
      <Section title="Game actions">
        <ActionsExample label="on, nothing under way">
          <ActionsPanel game={example({})} actions={buttons({ turn_on: false })} line={null} sending={false} onPress={ignore}
            onLock={ignore} />
        </ActionsExample>
        <ActionsExample label="off, nothing under way">
          <ActionsPanel
            game={example({ status: 'off', relay: 'off' })}
            actions={buttons({ turn_off: false, reboot: false }, 'off')}
            line={null}
            sending={false}
            onPress={ignore}
            onLock={ignore}
          />
        </ActionsExample>
        {COMMAND_EXAMPLES.map(([label, phase, over]) => (
          <ActionsExample key={label} label={label}>
            <ActionsPanel
              game={example({})}
              actions={hasEnded(phase) ? buttons({ turn_on: false }) : busy}
              line={commandLine(trackedExample(phase, over), 'dana@example.org')}
              sending={false}
              onPress={ignore}
            onLock={ignore}
            />
          </ActionsExample>
        ))}
        <ActionsExample label="refused: someone else holds it">
          <ActionsPanel
            game={example({})}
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
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="refused: the collector is offline">
          <ActionsPanel
            game={example({})}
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
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="no answer from juice">
          <ActionsPanel
            game={example({})}
            actions={buttons({ turn_on: false })}
            line={{ tone: 'problem', text: refusalText(new TypeError('Failed to fetch'), 'turn_off') }}
            sending={false}
            onPress={ignore}
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="juice can’t reach it: Lock greyed out">
          <ActionsPanel
            game={example({ status: 'unreachable' })}
            actions={buttons({}, null)}
            line={null}
            sending={false}
            onPress={ignore}
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="lock refused: switched meanwhile">
          <ActionsPanel
            game={example({})}
            actions={buttons({ turn_on: false })}
            line={{ tone: 'problem', text: lockRefusalText(new ApiError(409, 'relay_mismatch', 'relay is on', { relay: 'on' }), 'lock') }}
            sending={false}
            onPress={ignore}
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="locked: Unlock">
          <ActionsPanel game={example({})} actions={{ kind: 'locked', mode: 'off' }} line={null} sending={false} onPress={ignore} onLock={ignore} />
        </ActionsExample>
        <ActionsExample label="unlock refused">
          <ActionsPanel
            game={example({})}
            actions={{ kind: 'locked', mode: 'on' }}
            line={{ tone: 'problem', text: lockRefusalText(new ApiError(500, 'internal', 'the store is read-only'), 'unlock') }}
            sending={false}
            onPress={ignore}
            onLock={ignore}
          />
        </ActionsExample>
        <ActionsExample label="signed in without power control">
          <ActionsPanel game={example({})} actions={{ kind: 'not_allowed' }} line={null} sending={false} onPress={ignore}
            onLock={ignore} />
        </ActionsExample>
      </Section>
      <Section title="Open and close">
        {openAndCloseExamples(now).map(([label, panel, line]) => (
          <Example key={label} label={label}>
            <OpenAndClosePanel
              panel={panel}
              me="dana@example.org"
              line={line}
              busy={line?.tone === 'progress'}
              onStart={ignore}
              onStop={ignore}
              onDismiss={ignore}
            />
          </Example>
        ))}
        {PLAN_EXAMPLES.map(([label, plan]) => (
          <Example key={label} label={label}>
            <div className="space-y-2 p-4 text-muted-foreground">
              <PlanDetails text={planText(plan)} />
            </div>
          </Example>
        ))}
      </Section>
      <Section title="Recently">
        <Example label="every kind of entry, across four lists of at most five">
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(0, 5), 'dana@example.org')} now={now} />
          </Recently>
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(5, 11), 'dana@example.org')} now={now} />
          </Recently>
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(11, 17), 'dana@example.org')} now={now} />
          </Recently>
          <Recently>
            <RecentList entries={recentEntries(eventExamples(now).slice(17), 'dana@example.org')} now={now} />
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

// Four across: the seven statuses, then the games that aren't juice's, with
// row 3 left empty.
const MAP_EXAMPLE: Layout = {
  columns: 4,
  rows: 4,
  places: [
    ...STATUSES.map((status, i) => ({
      asset_id: `S${i}`,
      column: (i % 4) + 1,
      row: Math.floor(i / 4) + 1,
      name: statusLabel(status),
      short_name: null,
    })),
    { asset_id: 'M0028', column: 4, row: 2, name: 'Indiana Jones: The Pinball Adventure', short_name: null },
    { asset_id: 'M0025', column: 1, row: 4, name: 'The Sports Zone', short_name: null },
    { asset_id: 'M0099', column: 2, row: 4, name: null, short_name: null },
  ],
  version: 'v1',
  unplaced: [],
}

function outletExample(plug: number, fields: Partial<Outlet>): Outlet {
  return {
    plug_id: plug,
    alias: 'Unused',
    status: 'off',
    relay: 'off',
    draw_watts: 0,
    status_since: null,
    has_emeter: true,
    machine: null,
    device_id: 'DA',
    outlet: plug,
    ...fields,
  }
}

const OUTLET_EXAMPLES: Outlet[] = [
  ...STATUSES.map((status, i) =>
    outletExample(i + 1, {
      outlet: (i % 6) + 1,
      status,
      relay: status === 'off' ? 'off' : status === 'unreachable' ? null : 'on',
      draw_watts: status === 'off' || status === 'no_draw' ? 0 : status === 'unreachable' ? null : 120 + i * 10,
      alias: `${statusLabel(status)} - S${i}`,
      machine: { asset_id: `S${i}`, name: statusLabel(status) },
    }),
  ),
  outletExample(20, { outlet: 5, alias: 'Unused 9b - 5' }),
  outletExample(21, { outlet: 4, alias: 'West Neon', status: 'powered', relay: 'on', draw_watts: 38 }),
  outletExample(22, { outlet: 2, status: 'unreachable', relay: null, draw_watts: null }),
  outletExample(23, { outlet: null, has_emeter: false, draw_watts: null, status: 'powered', relay: 'on', alias: 'Duck Locker - M0037', machine: { asset_id: 'M0037', name: 'Duck Locker' } }),
]

function stripExample(deviceId: string, name: string, outlets: Outlet[]): Strip {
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
    outlets,
  }
}

const onStrip = (n: number, assetId: string) => outletExample(n, { alias: assetId, machine: { asset_id: assetId, name: assetId } })

const STRIP_EXAMPLES: Strip[] = [
  stripExample('DA', 'Row 1', [onStrip(1, 'S0'), onStrip(2, 'S1'), onStrip(3, 'S2'), onStrip(4, 'S3'), outletExample(5, {}), outletExample(6, {})]),
  stripExample('DB', 'Row 2', [onStrip(1, 'S4'), outletExample(2, {}), onStrip(3, 'S5'), onStrip(4, 'M0028'), outletExample(5, { alias: 'West Neon' }), outletExample(6, {})]),
  stripExample('DP', 'Plug', [outletExample(9, { outlet: null, alias: 'S6', machine: { asset_id: 'S6', name: 'Abandoned' } })]),
]

const LOOSE_ENDS: LooseEnd[] = [
  { kind: 'no_outlet', assetId: 'M0101', name: 'The Sports Zone' },
  { kind: 'not_on_map', assetId: 'M0050', name: 'Twilight Zone (with a name long enough to wrap)', where: 'Row 6, outlet 2', stripPath: '/outlets/D6' },
  { kind: 'unknown_game', label: 'Old Game - M0777', where: 'Row 7, outlet 1', stripPath: '/outlets/D7' },
]

const INDIANA_JONES = { assetId: 'M0028', name: 'Indiana Jones: The Pinball Adventure', outlet: { plugId: 31, where: 'Art row, outlet 1', stripPath: '/outlets/DC' } }
const BLACKOUT = { assetId: 'M0003', name: 'Blackout', outlet: { plugId: 42, where: 'Tile wall row, outlet 2', stripPath: '/outlets/DD' } }

// The Sports Zone replaces Indiana Jones; Cyclone, on an outlet, moves; The Incredible Hulk is put on; Blackout comes off.
const REVIEW_QUESTIONS: OutletQuestions = {
  arriving: [
    { assetId: 'M0101', name: 'The Sports Zone', newToMap: true, on: null, pair: INDIANA_JONES },
    { assetId: 'M0002', name: 'Cyclone', newToMap: false, on: { plugId: 33, where: 'Art row, outlet 3', stripPath: '/outlets/DC' }, pair: null },
    { assetId: 'M0011', name: 'The Incredible Hulk', newToMap: true, on: null, pair: null },
  ],
  leaving: [INDIANA_JONES, BLACKOUT],
}

const REVIEW_EXAMPLES: [string, OutletChoices, ReadonlySet<string>][] = [
  ['as first chosen: a replacement, a move and a new game unchanged, a game taken off freed', {}, new Set()],
  ['the replacement and the new game on other outlets, one outlet left as it is', { M0101: { kind: 'outlet', plugId: 41 }, M0011: { kind: 'outlet', plugId: 32 } }, new Set(['M0003'])],
]

function changed(state: OutletState, free = false): OutletRun {
  return free
    ? { kind: 'free', assetId: 'M0003', name: 'Blackout', ...BLACKOUT.outlet, replacing: null, state }
    : { kind: 'put', assetId: 'M0101', name: 'The Sports Zone', ...INDIANA_JONES.outlet, replacing: INDIANA_JONES, state }
}

const AFTER_SAVE_EXAMPLES: [string, OutletRun[] | null][] = [
  ['no outlet changes, a game to plug in', null],
  ['changing, the game to plug in held back until done', [changed({ kind: 'done' }), changed({ kind: 'changing' }, true)]],
  ['all done', [changed({ kind: 'done' }), changed({ kind: 'done' }, true)]],
  [
    'stopped at a refusal',
    [changed({ kind: 'failed', why: 'Sam is already naming Row 7, outlet 1. Try again when that’s done.' }), changed({ kind: 'not_tried' }, true)],
  ],
]

const CHANGE_STRIPS: Strip[] = [
  stripExample('DC', 'Art row', [
    outletExample(31, { alias: 'Indiana Jones - M0028', machine: { asset_id: 'M0028', name: 'Indiana Jones: The Pinball Adventure' }, status: 'attract', relay: 'on', draw_watts: 140, outlet: 1 }),
    outletExample(32, { outlet: 2, alias: 'Unused 9b - 2' }),
    outletExample(33, { outlet: 3, alias: 'West Neon', status: 'powered', relay: 'on', draw_watts: 38 }),
  ]),
  stripExample('DD', 'Tile wall row', [outletExample(41, { outlet: 1 }), outletExample(42, { outlet: 2 })]),
]

const CHANGE_MAP: Layout = {
  columns: 2,
  rows: 2,
  places: [{ asset_id: 'M0028', column: 1, row: 1, name: 'Indiana Jones: The Pinball Adventure', short_name: 'Indiana Jones' }],
  version: 'v1',
  unplaced: [
    { asset_id: 'M0101', name: 'The Sports Zone', short_name: null },
    { asset_id: 'M0102', name: 'Fireball (EM)', short_name: 'Fireball' },
  ],
}

const LABEL_PANEL_EXAMPLES: [string, Outlet, LabelActions][] = [
  ['a game’s', CHANGE_STRIPS[0]!.outlets[0]!, { kind: 'buttons', blocked: null }],
  ['an open outlet’s', CHANGE_STRIPS[0]!.outlets[1]!, { kind: 'buttons', blocked: null }],
  ['a strip juice can’t reach', CHANGE_STRIPS[0]!.outlets[0]!, { kind: 'buttons', blocked: 'juice can’t reach this strip, so its labels can’t be changed now.' }],
  ['an account that can’t switch power', CHANGE_STRIPS[0]!.outlets[0]!, { kind: 'not_allowed' }],
]

const INDY = { assetId: 'M0028', name: 'Indiana Jones: The Pinball Adventure' }
const MOVE_INDY: Change = { kind: 'put', plugId: 41, ...INDY }
const UNASSIGN_INDY = { plug_id: 31, device_id: 'DC', outlet: 1, before: 'Indiana Jones - M0028', after: 'Unused', action: 'unassign' } as const
const ASSIGN_INDY = { plug_id: 41, device_id: 'DD', outlet: 1, before: 'Unused', after: 'Indiana Jones: The - M0028', action: 'assign' } as const

const CONFIRM_EXAMPLES: [string, Change, Asked, string | null][] = [
  ['checking', MOVE_INDY, { kind: 'checking' }, null],
  ['a move: the game is on, its name shortened', MOVE_INDY, { kind: 'plan', plan: { writes: [UNASSIGN_INDY, ASSIGN_INDY], shortened: true } }, null],
  [
    'a put over a label that means something',
    { kind: 'put', plugId: 33, assetId: 'M0101', name: 'The Sports Zone' },
    { kind: 'plan', plan: { writes: [{ plug_id: 33, device_id: 'DC', outlet: 3, before: 'West Neon', after: 'Sports Zone - M0101', action: 'assign' }], shortened: false } },
    null,
  ],
  ['taking it off the floor, and the map too', { kind: 'free', plugId: 31, ...INDY }, { kind: 'plan', plan: { writes: [UNASSIGN_INDY], shortened: false } }, null],
  ['refused before asking', MOVE_INDY, { kind: 'refused', text: 'Sam is already moving Comet. Try again when that’s done.', retrying: false }, null],
  ['refused when sent', MOVE_INDY, { kind: 'plan', plan: { writes: [UNASSIGN_INDY, ASSIGN_INDY], shortened: true } }, 'Cyclone is on this outlet now. Take it off first.'],
  ['nothing to do', MOVE_INDY, { kind: 'plan', plan: { writes: [], shortened: false } }, null],
  [
    'naming an outlet',
    { kind: 'label', plugId: 33, label: 'East Neon' },
    { kind: 'plan', plan: { writes: [{ plug_id: 33, device_id: 'DC', outlet: 3, before: 'West Neon', after: 'East Neon', action: 'label' }], shortened: false } },
    null,
  ],
  [
    'marking an outlet unused',
    { kind: 'label', plugId: 33, label: '' },
    { kind: 'plan', plan: { writes: [{ plug_id: 33, device_id: 'DC', outlet: 3, before: 'West Neon', after: 'Unused', action: 'label' }], shortened: false } },
    null,
  ],
  [
    'a name refused',
    { kind: 'label', plugId: 33, label: 'M0042 sign' },
    { kind: 'refused', text: 'juice refused: “M0042 sign” has an asset id in it, which would put a game on this outlet: use Put a game on this outlet for that', retrying: false },
    null,
  ],
]

const MAP_LINE_EXAMPLES: [string, MapLine][] = [
  ['saving', { kind: 'saving' }],
  ['saved', { kind: 'saved' }],
  ['the save failed', { kind: 'failed', why: 'Can’t reach juice. Check the connection, then try again.' }],
  ['track of the change lost', { kind: 'lost' }],
]

function sentExamples(): [string, HeardRelabel][] {
  const label = (write: typeof UNASSIGN_INDY | typeof ASSIGN_INDY, phase: LabelWrite['phase'], error: string | null = null): LabelWrite => ({ ...write, phase, error })
  const relabel = (state: Relabel['state'], writes: LabelWrite[]): Relabel => ({
    relabel_id: 'r1',
    kind: 'put',
    state,
    asset_id: 'M0028',
    name: INDY.name,
    plug_id: 41,
    shortened: true,
    started_at: '2026-12-06T10:00:00Z',
    started_by: 'dana@example.org',
    writes,
  })
  return [
    ['running', { heard: 'live', relabel: relabel('running', [label(UNASSIGN_INDY, 'done'), label(ASSIGN_INDY, 'pending')]) }],
    ['done', { heard: 'live', relabel: relabel('done', [label(UNASSIGN_INDY, 'done'), label(ASSIGN_INDY, 'done')]) }],
    [
      'failed halfway: the old outlet cleared',
      { heard: 'live', relabel: relabel('failed', [label(UNASSIGN_INDY, 'done'), label(ASSIGN_INDY, 'failed', 'Tile wall row didn’t answer')]) },
    ],
    ['failed first: nothing changed', { heard: 'live', relabel: relabel('failed', [label(UNASSIGN_INDY, 'failed', 'refused'), label(ASSIGN_INDY, 'not_sent')]) }],
    ['track of it lost', { heard: 'lost', relabel: relabel('running', [label(UNASSIGN_INDY, 'pending'), label(ASSIGN_INDY, 'waiting')]) }],
    [
      'an outlet named',
      {
        heard: 'live',
        relabel: {
          ...relabel('done', [{ plug_id: 33, device_id: 'DC', outlet: 3, before: 'West Neon', after: 'East Neon', action: 'label', phase: 'done', error: null }]),
          kind: 'label',
          asset_id: null,
          name: null,
          plug_id: 33,
          shortened: false,
        },
      },
    ],
  ]
}

/** A sheet's body in place, with the dialog its title belongs to. */
function SheetBox({ children }: { children: ReactNode }) {
  return (
    <div className="relative flex max-w-md flex-col gap-3 rounded-t-lg border border-b-0 p-4">
      <Sheet open>{children}</Sheet>
    </div>
  )
}

const MAP_PLACE = { asset_id: 'M0018', column: 1, row: 1, name: 'Godzilla (Premium)', short_name: 'Godzilla' }

/** A sheet's body as the sheet draws it, in place: an open root gives its title and description the dialog they belong to. */
function SheetExample({ tile }: { tile: Tile }) {
  return (
    <div className="relative flex max-w-md flex-col gap-3 rounded-t-lg border border-b-0 p-4">
      <Sheet open>
        <GameSheetBody tile={tile} readAt={0} />
      </Sheet>
    </div>
  )
}

const MAP_GAMES: Game[] = [
  // Off locked off, and Powered locked on.
  ...STATUSES.map((status, i) =>
    example({
      asset_id: `S${i}`,
      name: statusLabel(status),
      status,
      lock_mode: status === 'off' ? 'off' : status === 'powered' ? 'on' : null,
    }),
  ),
  example({ asset_id: 'M0028', name: 'Indiana Jones: The Pinball Adventure', status: 'playing', activity: 'playing' }),
]

function example(fields: Partial<Game>): Game {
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
    lock_message: null,
    locked_since: null,
    pending_command: null,
    ...fields,
  }
}

function buttons(off: Partial<Record<Kind, false>>, lockAs: 'on' | 'off' | null = 'on') {
  return { kind: 'buttons', enabled: { turn_on: true, turn_off: true, reboot: true, ...off }, lockAs } as const
}

const busy = { kind: 'buttons', enabled: { turn_on: false, turn_off: false, reboot: false }, lockAs: null } as const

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

const OUTLET_ON: OutletActions = { kind: 'buttons', enabled: { turn_on: false, turn_off: true } }
const OUTLET_BUSY: OutletActions = { kind: 'buttons', enabled: { turn_on: false, turn_off: false } }
const OUTLET_SHEET_EXAMPLES: [string, OutletActions, Line | null][] = [
  ['on, nothing under way', OUTLET_ON, null],
  ['turning off', OUTLET_BUSY, commandLine(trackedExample('awaiting_relay', {}), 'dana@example.org')],
  ['turned off', { kind: 'buttons', enabled: { turn_on: true, turn_off: false } }, commandLine(trackedExample('confirmed', {}), 'dana@example.org')],
  ['failed', OUTLET_ON, commandLine(trackedExample('failed', { error: 'strip did not answer' }), 'dana@example.org')],
  ['someone else turning it off', OUTLET_BUSY, commandLine(trackedExample('dispatching', { actor: 'sam@example.org' }), 'dana@example.org')],
  ['refused', OUTLET_ON, { tone: 'problem', text: 'Couldn’t turn off: the collector is offline' }],
  ['signed in without power control', { kind: 'not_allowed' }, null],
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
    // Locks: the longest message a lock can carry, none, an unlock, and juice's after an overload.
    {
      action: 'lock',
      lock_mode: 'off',
      actor: 'sam@example.org',
      message: 'Left flipper coil out, parts ordered from Marco, due Friday. Please leave it off until then and tell the front desk if anyone asks about it; the playfield glass is also off.',
    },
    { action: 'lock', lock_mode: 'on', actor: 'dana@example.org' },
    // A message with nowhere to wrap: it must still break, not push the time off the row.
    { action: 'lock', lock_mode: 'off', actor: 'lee@example.org', message: 'https://flipfix.theflip.museum/problems/' + 'x'.repeat(158) },
    { action: 'unlock' },
    { action: 'lock', lock_mode: 'off', source: 'overload', actor: 'system', message: 'Drew too much power: 812 W sustained against a 140 W baseline' },
    { source: 'overload', actor: 'system', error: '812W sustained vs 140W baseline' },
    // Labels: a move (its two outlets, one change), one that failed, and a game put on an outlet.
    { action: 'assign', operation_id: 'r1', plug_id: 2, message: 'Example - M0000' },
    { action: 'unassign', operation_id: 'r1', message: 'Unused' },
    { action: 'unassign', operation_id: 'r2', result: 'error', error: 'the strip did not answer (after 6 attempts)', message: 'Unused' },
    { action: 'assign', operation_id: 'r3', actor: 'dana@example.org', message: 'Example - M0000' },
    // What the detectors on trial noticed.
    { source: 'fuse', actor: 'system', result: 'shadow', error: '190 W of sustained heating against a 154 W limit' },
    { source: 'stuck_load', actor: 'system', result: 'shadow', error: 'a steady 88 W for over 90 seconds; it idles at 44 W and normally sits no higher than 60 W' },
  ]
  const ago = [2, 40, 40, 75, 60 * 6, 60 * 30, 60 * 50, 60 * 50, 60 * 24 * 9, 60 * 24 * 9, 60 * 24 * 400, 5, 60, 75, 90, 60 * 30, 60 * 30, 10, 10, 20, 30, 45, 50]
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
    lock_mode: null,
    message: null,
    ...row,
  }))
}

function minutesAgo(now: number, minutes: number): string {
  return new Date(now - minutes * 60_000).toISOString()
}

/** One game in each status, as the server would send it, for twelve minutes. */
function statusExamples(now: number): Record<Status, Game> {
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

const PLAN_EXAMPLES: [string, OperationPlan][] = [
  [
    'confirming all off: empty outlets, games, some in play',
    {
      kind: 'all_off',
      targets: [{ asset_id: null, name: 'Spare 3' }, ...['Gorgar', 'Comet', 'Firepower'].map((name) => ({ asset_id: 'M0000', name }))],
      skipped: [
        { asset_id: 'M0001', name: 'Monopoly', reason: 'playing' },
        { asset_id: 'M0002', name: 'Star Trek: The Next Generation', reason: 'playing' },
        { asset_id: 'M0003', name: 'Blackout', reason: 'locked_on' },
        { asset_id: 'M0004', name: 'Junk Yard', reason: 'already_off' },
      ],
    },
  ],
  ['confirming all on: nothing to do', { kind: 'all_on', targets: [], skipped: [{ asset_id: 'M0004', name: 'Comet', reason: 'already_on' }] }],
]

function operationExample(now: number, over: Partial<BulkOperation>): BulkOperation {
  const games = ['Gorgar', 'Comet', 'Firepower', 'Whirlwind'].map((name, i) => ({ asset_id: `M000${i}`, name }))
  return {
    operation_id: 'op1',
    kind: 'all_off',
    state: 'running',
    started_at: new Date(now - 2 * 60_000).toISOString(),
    started_by: 'lee@example.org',
    targets: [{ asset_id: null, name: 'Spare 3' }, ...games],
    current: null,
    switched: [],
    failed: [],
    skipped: [
      { asset_id: 'M0005', name: 'Monopoly', reason: 'playing' },
      { asset_id: 'M0006', name: 'Junk Yard', reason: 'already_off' },
      { asset_id: 'M0007', name: 'Blackout', reason: 'already_off' },
    ],
    ...over,
  }
}

function openAndCloseExamples(now: number): [string, OpenAndClose, { text: string; tone: 'progress' | 'problem' } | null][] {
  const op = (over: Partial<BulkOperation>) => operationExample(now, over)
  const first = op({}).targets.slice(0, 3)
  const all = op({}).targets
  const refusal = startRefusalText(new ApiError(409, 'operation_in_progress', 'busy', { operation: op({ kind: 'all_on' }) }))
  const buttons = { kind: 'buttons' } as const
  const shown = (now: Extract<OpenAndClose, { kind: 'shown' }>['now'], summary: HeardOperation | null = null): OpenAndClose => ({
    kind: 'shown',
    summary,
    now,
  })
  const running = (stop: StopButton, over: Partial<BulkOperation> = {}) =>
    ({ kind: 'running', operation: op({ switched: first, ...over }), stop }) as const
  const ended = (over: Partial<BulkOperation>): HeardOperation => ({ heard: 'live', operation: op(over) })
  return [
    ['nothing running', shown(buttons), null],
    ['starting', shown(buttons), { text: 'Starting…', tone: 'progress' }],
    ['refused: someone else’s run', shown(buttons), { text: refusal, tone: 'problem' }],
    ['running', shown(running('offered', { current: all[3] ?? null })), null],
    ['stopping: juice stops between games', shown(running('asked')), null],
    ['running, seen without power control', shown(running('not_allowed')), null],
    ['finished', shown(buttons, ended({ state: 'complete', switched: all })), null],
    [
      'finished, with failures',
      shown(
        buttons,
        ended({
          state: 'complete',
          switched: all.slice(0, 3),
          failed: all.slice(3).map((t) => ({ ...t, error: 'relay never confirmed' })),
        }),
      ),
      null,
    ],
    ['stopped', shown(buttons, ended({ state: 'cancelled', switched: first })), null],
    ['lost track', shown(buttons, { heard: 'lost', operation: op({ switched: first }) }), null],
    [
      'finished here, someone else’s run going',
      shown(running('offered', { operation_id: 'op2', kind: 'all_on', started_by: 'lee@example.org' }), ended({ state: 'complete', switched: all })),
      null,
    ],
  ]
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
