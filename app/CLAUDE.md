# CLAUDE.md — the v2 web app

The new juice web app: a mobile-first client for `/api/v2`, replacing the v1
pages in `juice/server.py` and `juice/web/`. juice serves its build at its
root, with v1 under `/old/` (`juice/app_files.py`): `npm run build` locally,
or the Docker image's Node stage in production.

Read before building a screen:

- `docs/app-v2/README.md`: who uses juice and for what.
- `docs/app-v2/information_architecture.md`: the screens, their URLs and the
  navigation rules.
- `docs/app-v2/technology.md`: why this stack, and the setup decisions below.
- `docs/app-v2/floor_map.md`: the hub's floor map, its decisions and the room's layout.
- `api_v2.md`: the wire contract. The app may use **nothing** that is not in
  it. If a screen needs something the API lacks, say so; don't work around it.
- `status_vocabulary.md`: what a game's status can be.

## Stack

TypeScript (strict) · React 19 · Vite 8 · Tailwind 4 · shadcn/ui on Radix ·
React Router 7 · Zustand · TanStack Query · Recharts. Vitest + Testing Library for
components, the Playwright harness in `tests/e2e/` end to end.

**These versions are newer than most training data.** Check the installed
version's docs before relying on memory:

- Tailwind 4 is configured in CSS (`@theme` in `src/index.css`). There is no
  `tailwind.config.js`; don't create one.
- Vite 8 bundles with Rolldown; build options are under `build.rolldownOptions`.
- shadcn components are added with `npx shadcn add <name>` and live in
  `src/components/ui/`. They are our code: edit them, don't wrap them to
  change their look.

## Running it

Always against a real server, never fake data. The seeded fixture server is the
default:

    uv run python -m tests.e2e.serve --port 8150 --interactive --with-problems
    cd app && npm run dev        # proxies /api to JUICE_TARGET (default :8150)

`GET /login` on the fixture server mints an operator session (dev auth). Check
every screen both logged out and logged in.

Against production, only with writes off and only when asked: see the prototype
notes on `proto/ui-v2` (`prototype/README.md`). An operator session cookie is a
live 30-day credential; never print it, commit it, or put it in a command line.

## How to make a change

Small slices: one screen, or one state of one screen, at a time. Each slice
goes through these steps in order.

### 1. Plan

Before code, write down what the slice does, in the IA doc's words, and what
"done" looks like as a list of things a user can see or do. For a new screen,
show the plan and wait for agreement before building.

### 2. Test first

- **Outside in.** Start with a Playwright test against the seeded server that
  does what the user does: "logged in, tap Reboot on an abandoned game, see
  Rebooting…, then Attract". Run it and watch it fail.
- **Then the pieces.** For each piece of logic the slice needs, write a Vitest
  test, watch it fail **for the reason you expect**, write the least code that
  passes, then tidy with the tests green.
- **Never weaken a test to make it pass.** If a test was wrong, fix it in its
  own step and say why.
- **Every state, not just the happy one.** For each screen, test: loading;
  empty; error; logged out; a session that ended; the stream dropped and
  recovered; a command pending, confirmed, failed and refused; a game
  unreachable; a game locked. The fixture server's `--with-problems` and
  `--interactive` give you most of these for real.
- **Query by role and label** (`getByRole('button', { name: 'Reboot' })`),
  never by class or test id. That is how a screen reader sees the page, so a
  test that can't find a control by its name has found an accessibility bug.
- **Control time.** Code reads the clock through one injected source; tests
  use fake timers. "Abandoned for 12 min" must be testable without waiting.

### 3. Check it yourself

All of these pass before a change is called done:

    npm run typecheck     # tsc -b, strict
    npm run lint          # oxlint; React rules are errors, not warnings
    npm test              # vitest
    npm run e2e           # Playwright against the seeded server, with axe
    npm run screenshots   # every screen, phone + tablet, logged out + in

Two hooks enforce part of this (`.claude/hooks/`): every edit to an `app/`
source file runs the type check and lint, and finishing with uncommitted `app/`
changes runs the unit tests. Their failures come back to you; fix them rather
than working around them. The e2e tests and screenshots are still yours to run.

**Look at the screenshots.** Don't judge a screen from its source. Compare
against the IA doc's description of that screen, at 390 × 844 first. Check:
can you tell every status apart at a glance, is every tap target big enough,
does anything overflow? In lists a long game name clips to keep rows one
line; on a game's own page it must be shown in full.

### 4. Independent review

Run the **`app-reviewer`** agent (`.claude/agents/app-reviewer.md`) on the
change. Give it the diff, the IA section for the screen, and the commands to
run, **not** your account of what the change does or why it is right: the
point is a reading that isn't anchored on yours.

Fix each finding, or say why not. Report to the user what the reviewer found,
what you changed, and anything you declined, with the reason.

### 5. A person checks it on a phone

Agents can't judge how a screen feels: whether a press-and-hold is too long,
whether a list scrolls well, whether text reads in the museum's light. Ask the
user to try any new interaction on a real phone before calling it finished.

## The domain, expressed once

The app's correctness lives in its domain code. Keep that code small, plain and
obvious, and keep it out of components.

- **`src/domain/` is plain TypeScript, no React.** Statuses and their labels
  and colours, the command lifecycle, a bulk operation's progress and skip
  reasons, what a logged-out viewer may see, durations and watts as text. Every
  function there has Vitest tests.
- **Components render; the domain decides.** If a component contains an `if`
  about what something *means* ("is this game a problem?", "can this be
  rebooted?"), that decision belongs in `src/domain/` with a test, and the
  component calls it.
- **One word per concept, the same everywhere:** code, UI text, tests and
  docs. Use the words in `domain_model.md` and `status_vocabulary.md`:
  game, strip, outlet, circuit, command, operation, status, relay, draw,
  activity, lock. Not "device" in the UI (it's a strip), not "plug" (outlet),
  not "state" (status, or activity). API keys keep their names (`device_id`,
  `plug_id`); the words around them don't follow. **Game, not machine**, as
  the museum says it: the server and its documents say machine, and so do the
  API's own names (`/api/v2/machines`, the schema's `Machine`, which the app
  takes as `Game` in `src/domain/games.ts`). The server's messages are shown
  as it sends them (`e2e/words.spec.ts` checks the screens).
- **Make illegal states unrepresentable.** Model each thing that can be in
  several states as a discriminated union, not a set of booleans. A command is
  `pending | confirmed | failed | refused`, never `isPending && !isFailed`.
- **Switch exhaustively.** Every `switch` on a status, phase or kind ends in a
  `never` check, so adding a value to the API fails the type check everywhere
  it needs handling.
- **Name things for what they are in the museum**, not for how they are built:
  `abandonedGames(floor)`, not `filterGamesByStatus(games, 'abandoned')`.
  Read aloud, domain code should make sense to the front desk.
- **Small and boring beats clever.** No abstraction until the third use, no
  generic helpers for one caller, no layer that only forwards calls.

## A states gallery

A dev-only route, `/_states`, renders every component in every state side by
side: each of the seven statuses, a command in each phase, locked on and off,
logged out, a long game name, an empty list. It is screenshotted with the
rest, so a visual change to any state shows up without having to arrange that
state on a live server.

## Rules

### Data

- **Types come from the schema**, generated, never hand-written. The schema
  (`api_v2.schema.json`) is itself generated from the msgspec types in
  `juice/api/v2/wire.py` by `uv run python -m juice.api.v2.schema`, and
  committed. If a payload doesn't match what a screen needs, the fix is in
  `wire.py` and the handler (then regenerate both), not a cast or a local type.
- An optional field (`plug_id?: number`) is one anonymous callers don't get.
  A screen that needs it is a signed-in-only screen, or must handle its
  absence.
- **Live state lives in the Zustand floor store**, fed by `/api/v2/stream`.
  Components subscribe through selectors to exactly what they show; never
  select the whole store. Never put the floor in React context, and never
  start a fetch from an effect that depends on live data: that is how the
  prototype refetched the audit log on every tick.
- **REST reads go through TanStack Query.** No hand-rolled `useEffect` fetches.
- No `Date.now()` or other impure calls during render; read the time from a
  ticking hook.

### Status

- Render `status` from the API. **Never derive it** from `relay`, `draw` or
  `activity`; if a screen seems to need that, the server is missing something.
- Seven statuses, one label and one colour each, defined in **one** module that
  every screen uses: `unreachable` Unreachable, `off` Off, `no_draw` No draw,
  `powered` Powered, `attract` Attract, `playing` Playing, `abandoned`
  Abandoned. Colours per `status_vocabulary.md` §2.
- When `activity` is unknown, show the reason (`activity_unknown_because`),
  e.g. "uncalibrated — play time not measurable", never a blank.
- "On" means the relay. Nothing else is called "on".

### Actions

- Every power action shows **pending → confirmed / failed**, from the
  command's lifecycle (`api_v2.md` §6), not from the HTTP response. A 202
  means "accepted", not "done".
- Show refusals with their reason, including who holds a conflicting command
  or operation ("Dana is rebooting this").
- All on / all off never run on one tap: a confirmation that says what will
  happen and what will be skipped, from the server's preview. A plain confirm
  button; no press-and-hold on top of it.

### Navigation and identity

- The app is served at `/`, and v1 at `/old/` until it is retired; the
  settings menu's "Old Juice version" (signed in only) is the way there. Write routes as they are
  (`/m/:asset_id`) and leave the router's base path to add any prefix.
  Old `/app/…` addresses redirect to the root.
- Games are addressed by `asset_id` (`/m/M0021`), never `plug_id`.
- A game's name, wherever it appears, links to its page.
- Every screen has a URL, the bottom navigation bar with Home in it, and search.

### Public vs signed in

- One set of screens. Logged out, hide actions, actor names, cost and wiring;
  don't build a second version of a screen.
- The API already redacts. The app hides controls; it never relies on hiding
  for security.
- A session that **ended** is loud: a banner with a one-tap "Sign in again".
  A visitor who never signed in sees no banner.

### Look and feel

- Phone first (390 × 844), then the front-desk tablet, which must be readable
  from three feet away. Laptop last.
- Touch targets at least 44 × 44 px. High contrast; the floor is dim.
- Use the project theme in `src/index.css`. No stock shadcn look, no gradients,
  no decorative colour: colour carries status.

### Reliability

- **The tablet runs all day.** The stream reconnects on its own with backoff,
  resyncs from `/floor` when it does, and the screen says when it is showing
  stale data. Playwright covers this by taking the page offline and back.
- **Never fail silently.** Every error a user could cause or suffer has
  visible text that says what happened and what to do. No empty `catch`.
- **No unhandled promise.** Every async call in an event handler is awaited
  or its error is caught and shown.

### Code

- One screen per file in `src/screens/`, named after the IA's screen names.
- Keep components small enough to test; logic that can be a plain function is
  one, in `src/domain/`, with a Vitest test.
- Don't import anything from `juice/` (Python) or `juice/web/` (v1).
