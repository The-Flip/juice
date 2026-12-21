# V2 App — Technology Decisions

**Status: accepted, 2026-11-29.** One detail remains open (§5). Picks the stack for the new web app and,
mostly, the setup around it. Most of the code will be written by coding agents,
so the deciding question throughout is: **can an agent check its own work?**
The screens are in [`information_architecture.md`](information_architecture.md);
the instructions an agent reads before working in the app are in
[`app/CLAUDE.md`](../../app/CLAUDE.md).

---

## 1. Evidence: the prototype

The `proto/ui-v2` branch (September 2026) built six screens on React,
TypeScript, Vite, Tailwind and shadcn/ui, against both fake data and a real
`/api/v2`. Re-checked on 2026-11-29:

| | Result |
|---|---|
| Size | ~2,200 lines of app code, plus 14 shadcn components |
| Type check (`tsc -b`) | Clean |
| Production build | 0.4 s |
| Bundle | 719 kB JS, 216 kB compressed: mostly Recharts and Radix |
| Lint (oxlint) | 3 warnings, all real: state set inside an effect, `Date.now()` during render, a non-component export breaking fast refresh |
| Against production | Worked, logged out and as an operator, including the SSE stream through the dev proxy |

Two bugs it shipped with show where the risk is:

- **Hand-written types drifted from the server.** The audit log used
  `on`/`off` where the server sends `turn_on`/`turn_off`. The fake data in
  `mock.ts` had the same mistake, so fixture mode could never catch it.
- **A re-render bug.** The machine page reloaded its audit log on every live
  tick, because the context holding the floor was rebuilt on every tick. React
  effects and re-renders are where agents go wrong most, and live data at up
  to 4 Hz turns those mistakes into real load.

Neither is a reason to change the stack. Both are reasons to change the setup.

---

## 2. Decision: the stack

| Layer | Choice | Why | Considered instead |
|---|---|---|---|
| Language | **TypeScript, strict** | The compiler is the fastest feedback an agent gets, seconds and no browser | Plain JS (today's `juice/web`): testable, but nothing catches drift from the server |
| UI | **React 19** | The framework agents have seen most code for, so they write it most fluently | **Svelte 5**: less code, but far less training data, and agents mix in Svelte 4 syntax. **htmx / server-rendered**: suits a Python team, but heads back toward a 7,400-line `server.py` of inline templates, and `/api/v2` was built for a separate client |
| Build | **Vite** | Fast, standard, and what the prototype proved | — |
| Styling | **Tailwind 4** | Styles live next to the markup they affect, so an agent changes one file, not two | CSS modules |
| Components | **shadcn/ui on Radix** | Components are copied into the repo, so an agent can read and change them like any other file; Radix handles accessibility | A packaged library (MUI, Mantine): its internals are out of reach |
| Routing | **React Router 7** | Proven in the prototype; covers the IA's URL scheme | TanStack Router: typed routes, marginal gain |
| Live state | **Zustand**, one floor store fed by SSE | Components subscribe to the machines they show through selectors, so a tick re-renders only what changed | React context (the prototype): rebuilds everything on every tick. Plain `useSyncExternalStore`: enough for a small store, but Zustand's selectors are the pattern agents know |
| REST reads | **TanStack Query** | Caching, refetch and loading states without hand-written effects, which removes the most common agent mistake | Hand-rolled `useEffect` fetches (the prototype) |
| Charts | **ECharts**, loaded only by a page with a graph | Pinch, drag and flick on a phone, stacking, and thousands of points; see `power_graphs.md` | Recharts (the first prototype): no public way to enable its pinch and drag. Lightweight Charts, uPlot: no stacking |

---

## 3. Decision: the setup around it

These matter more than the stack. Each one gives an agent a way to find its own
mistakes.

### 3.1 One schema for `/api/v2`, derived from Python, checked from both sides

`/api/v2` handlers build plain dicts today, so there is nothing to generate
types from. The source of truth becomes **typed Python payloads**:

- **Server side:** every `/api/v2` response body and SSE event is defined as a
  **msgspec `Struct`** in `juice/api/v2/wire.py`, and the handlers build those
  instead of bare dicts.
- **The schema is generated** from those types as JSON Schema by
  `uv run python -m juice.api.v2.schema`, into `api_v2.schema.json` at the
  repo root. The file is **committed**, so any change to the wire shape shows
  up in review as a diff to it.
- **Client side:** TypeScript types are **generated** from that schema
  (`json-schema-to-typescript`), never written by hand.

Two conventions in the types carry the redaction rules (api_v2.md §8):

- A key that is **always present** has no default, and is `null` when it has
  no value. `pending_command: null` is an answer.
- A key **anonymous callers don't get** defaults to `msgspec.UNSET`, which
  msgspec leaves out of the object entirely. In TypeScript it comes out
  optional (`plug_id?: number`), so the app's types say exactly which fields a
  logged-out screen may not rely on.

Tests keep the format from breaking by accident
(`tests/test_api_v2_schema.py`):

- **The committed schema is current.** A test regenerates the schema and fails
  if it differs from the committed file. Changing a payload is then a
  deliberate act: regenerate, commit, and see the client's type check pass.
- **Responses match their type.** Real responses, logged out and logged in,
  with a command in flight and with the strip unreachable, are decoded strictly
  into their wire type, which forbids unknown keys and requires every required
  one. msgspec does not check types when a `Struct` is built, so this decode is
  what catches a handler sending something its type doesn't declare.
- **The client compiles against it.** A payload change that breaks a screen
  fails `npm run typecheck`, in the same CI run.

This is the single biggest change from the prototype.

#### The msgspec trial (2026-11-29, branch `try-msgspec`)

Converted `GET /api/v2/me` and the machine view (`/machines`,
`/machines/{asset_id}`), with no change to the bytes on the wire. The full
suite passes (1,716 tests). Breaking a type on purpose (dropping `Me.email`)
failed both the freshness test and the operator response tests. The generated
TypeScript was clean: literal unions for every status, phase and kind,
operator-only fields optional.

What it found:

- **"Operator-only" can't be "required for operators."** A field is optional in
  the type because anonymous callers don't get it, so an operator response that
  lost `plug_id` would still decode. The existing redaction test in
  `tests/test_api_v2.py`, which checks the operator payload *has* those keys,
  stays necessary.
- **Timestamps stay strings for now.** msgspec encodes an aware UTC `datetime`
  with a `Z` suffix where the handlers send `+00:00`. Both are valid RFC 3339,
  but switching is a wire change and should be made once, deliberately.
- **The conversion can go a piece at a time.** The machine view builds its
  `Struct` and hands callers a dict (`msgspec.to_builtins`), so the floor and
  the stream, which compose machine dicts, did not have to change yet. Their
  own envelopes are the next pieces to type.

### 3.2 No fake-data mode: develop against the seeded server

`tests/e2e/serve.py` runs the real server on a production-shaped fixture
database, with working power commands (`--interactive`) and problem machines
(`--with-problems`). Hand-written fake data in the client drifts from the
server and hides it, as `mock.ts` did. The app has one mode, pointed at a
real server.

### 3.3 Warnings fail the build

TypeScript strict mode, and oxlint with React's rules (hooks, purity,
set-state-in-effect) as **errors**, in CI and in the pre-commit check. All
three warnings in the prototype were real problems.

### 3.4 The agent can see the page

- **Component tests:** Vitest with Testing Library, the way `juice/web` has
  `node --test`.
- **End-to-end:** the existing Playwright harness in `tests/e2e/` and its
  seeded server.
- **Screenshots:** a script that screenshots every screen at phone
  (390 × 844) and tablet sizes, logged out and logged in. Playwright's browsers
  must be installed on the development machine (they were not on 2026-11-28,
  which is why the prototype was never screenshotted).

### 3.5 Written design rules

`app/CLAUDE.md` holds the rules an agent cannot infer: the status vocabulary
and its colours, the redaction boundary, touch-target sizes, the command
lifecycle, and a deliberate shadcn theme so the app does not have the stock
look.

It also sets how a change is made (§ "How to make a change" there):

- **Test first, outside in.** A Playwright test of what the user does, against
  the seeded server, before the code; Vitest tests first for every piece of
  logic; every state of a screen tested, not just the happy one. Tests find
  controls by role and name, so a missing accessible name fails a test, and
  every screen gets an automated accessibility check (`@axe-core/playwright`).
- **The domain in one place.** `src/domain/` is plain TypeScript with the
  meaning of things (statuses, commands, operations, what the public sees) in
  the words of `domain_model.md`; components only render.
- **An independent reviewer.** The `app-reviewer` agent
  (`.claude/agents/app-reviewer.md`) reviews each change for reliability,
  simplicity and maintainability. It is given the diff and the screen's IA
  section, not the author's explanation, so its reading isn't anchored on the
  author's.
- **A states gallery** (`/_states`, dev only) that renders every component in
  every state, screenshotted with the rest.
- **A person on a real phone** checks every new interaction; agents can't
  judge feel.
- **Hooks that enforce the checks** (`.claude/settings.json`,
  `.claude/hooks/`): after every edit to an `app/` source file the type check
  and lint run, and a failure goes straight back to Claude; before Claude
  finishes with uncommitted `app/` changes, the unit tests run, and a failure
  sends it back once. Both do nothing until `app/package.json` exists.

### 3.6 Served by juice, same origin, at `/`

The built app is static files served by aiohttp, on the same origin as the API.
The session cookie then just works; the prototype's cookie-injecting proxy
remains a development tool only.

The app started at **`/app/`** beside v1 at `/`. It became the default before
it had every v1 feature: it is now at **`/`** (a machine page is `/m/M0021`),
v1's pages moved under **`/old/`** until v1 is retired, and the old addresses
of both redirect (`/app/m/M0021` → `/m/M0021`, `/machine/7` →
`/old/machine/7`). The IA's paths are written without a prefix and the
router's base path supplies one, so the app's side of the move was one
setting.

The code lives in the **`app/`** directory at the repo root.

---

## 4. Consequences and costs

- **A Node build step in production.** The `Dockerfile` is a two-stage build:
  Node builds `app/dist`, the Python image copies it in, and juice serves it at
  `/` (`juice/app_files.py`). Node stays out of the running image.
- **Typed payloads in every handler.** Converting `/api/v2`'s handlers from
  bare dicts is real work, and the first piece of it, before the app needs the
  types. After that, a payload change means regenerating and committing the
  schema. That cost is the point: the change is visible on both sides.
- **Three JS toolchains for a while.** `juice/web` (v1, `node --test`), the
  e2e Playwright suite, and `app/`. v1 is frozen and goes away when the new
  app replaces it.
- **Newer versions than agents know well.** Tailwind 4 is configured in CSS,
  not `tailwind.config.js`; Vite 8 bundles with Rolldown; React 19 changed
  some APIs. `app/CLAUDE.md` says so, so an agent checks before relying on
  memory.

---

## 5. Decisions and what remains open

Settled 2026-11-29:

1. **Mount path:** `/`, with v1 under `/old/` until it is retired (§3.6).
2. **Schema:** derived from typed Python payloads, with tests that the
   committed schema is current and that responses match it (§3.1).
3. **Live state:** Zustand (§2).
4. **Directory:** `app/`.
5. **Payload library:** msgspec, after a trial on `/me` and the machine view
   (§3.1). It emits JSON Schema itself, its `UNSET` expresses "absent for
   anonymous callers" directly, and it is a single small dependency.
   `TypedDict` would have needed pydantic to produce a schema, and pydantic
   models are the heaviest option for what is only a shape.

Still open:

- **When to switch timestamps** from ISO strings to `datetime`, which changes
  `+00:00` to `Z` on the wire (§3.1).
