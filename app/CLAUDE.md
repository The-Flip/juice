# CLAUDE.md — the v2 web app

The new juice web app: a mobile-first client for `/api/v2`, replacing the v1
pages in `juice/server.py` and `juice/web/`. It is **not scaffolded yet**;
commands below are the intended ones.

Read before building a screen:

- `docs/app-v2/README.md`: who uses juice and for what.
- `docs/app-v2/information_architecture.md`: the screens, their URLs and the
  navigation rules.
- `docs/app-v2/technology.md`: why this stack, and the setup decisions below.
- `api_v2.md`: the wire contract. The app may use **nothing** that is not in
  it. If a screen needs something the API lacks, say so; don't work around it.
- `status_vocabulary.md`: what a machine's status can be.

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

## Checking your work

Before saying a change is done, all of these pass:

    npm run typecheck     # tsc -b, strict
    npm run lint          # oxlint; React rules are errors, not warnings
    npm test              # vitest
    npm run screenshots   # every screen, phone + tablet, logged out + in

**Look at the screenshots.** Don't judge a screen from its source. Compare
against the IA doc's description of that screen, at 390 × 844 first.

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
  `powered` Powered, `attract` Attract, `playing` In play, `abandoned`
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
- All on / all off never run on one tap: a confirmation sheet that says what
  will happen and what will be skipped, then press-and-hold.

### Navigation and identity

- The app is served at `/app/` while v1 holds `/`. Write routes without the
  prefix (`/m/:asset_id`); the router's base path adds it. Never hard-code
  `/app/` in a link.
- Machines are addressed by `asset_id` (`/m/M0021`), never `plug_id`.
- A machine's name, wherever it appears, links to its page.
- Every screen has a URL, a "Floor" home control, and search.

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

### Code

- One screen per file in `src/screens/`, named after the IA's screen names.
- Keep components small enough to test; logic that can be a plain function is
  one, with a Vitest test.
- Don't import anything from `juice/` (Python) or `juice/web/` (v1).
