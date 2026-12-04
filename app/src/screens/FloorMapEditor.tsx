import { useEffect, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { useBlocker, useLocation } from 'react-router'
import { ApiError, requestProblem, sendJson } from '@/api/client'
import { FLOOR_MAP_KEY, useFloorMap } from '@/api/floorMap'
import { useSession } from '@/api/me'
import type { FloorMap } from '@/api/schema'
import { EditorMap, type SpotView } from '@/components/EditorMap'
import { LoadError } from '@/components/LoadError'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog'
import { Button } from '@/components/ui/button'
import { Sheet, SheetContent, SheetDescription, SheetTitle } from '@/components/ui/sheet'
import {
  changes,
  changeWhere,
  drop,
  everyGame,
  gameAt,
  placedFrom,
  placesToSave,
  putAt,
  spotName,
  takeOff,
  type EditorGame,
  type Placed,
  type Spot,
} from '@/domain/floorEdit'
import { tileNames } from '@/domain/floorMap'
import { signInHref } from '@/domain/session'

/**
 * Edit floor map (`/floor-map/edit`), from the gear menu: where every game
 * stands, changed in a draft and saved by hand (docs/app-v2/floor_map.md,
 * "Editing the map"). Only for someone who can control power.
 */
export function FloorMapEditor() {
  const session = useSession()
  const here = useLocation()
  let content
  switch (session.data?.kind) {
    case undefined:
      content = null
      break
    case 'visitor':
    case 'ended':
      content = (
        <div className="flex flex-col items-start gap-3 px-4 md:px-0">
          <p>Sign in to edit the floor map.</p>
          <Button asChild>
            <a href={signInHref(here.pathname)}>Sign in</a>
          </Button>
        </div>
      )
      break
    case 'signed_in':
      content = session.data.canControlPower ? <Editor /> : <p className="px-4 md:px-0">Your account can’t change the floor map.</p>
      break
    default: {
      const unknown: never = session.data
      throw new Error(`unknown session: ${JSON.stringify(unknown)}`)
    }
  }
  return (
    // No side margins on a phone, as on the hub: the map takes the full width,
    // and its names need every pixel of it. The text keeps its own.
    <main className="mx-auto w-full max-w-2xl py-3 md:px-4">
      <h1 className="mb-3 px-4 text-xl font-semibold md:px-0">Edit floor map</h1>
      {content}
    </main>
  )
}

/** A draft: the layout it was edited from, where every game stands in it now, and each draft before, for Undo. */
interface Draft {
  base: FloorMap
  placed: Placed
  before: Placed[]
}

type SaveProblem = { kind: 'layout_changed' } | { kind: 'other'; text: string }

function Editor() {
  const map = useFloorMap()
  const queryClient = useQueryClient()
  // Null until the first change: until then the editor shows the map as read, and follows it.
  const [draft, setDraft] = useState<Draft | null>(null)
  const [picked, setPicked] = useState<string | null>(null)
  const [askingFor, setAskingFor] = useState<Spot | null>(null)
  const [reviewing, setReviewing] = useState(false)
  const [saving, setSaving] = useState(false)
  const [problem, setProblem] = useState<SaveProblem | null>(null)
  // What last happened, said in the bar: a move, a refusal, a save.
  const [said, setSaid] = useState('')
  const [dragging, setDragging] = useState<{ assetId: string; over: Spot | null } | null>(null)
  const bar = useRef<HTMLDivElement>(null)

  const base = draft?.base ?? map.data
  const saved = base ? placedFrom(base) : {}
  const placed = draft?.placed ?? saved
  const pending = changes(saved, placed)
  const unsaved = pending.length > 0

  const blocker = useBlocker(({ currentLocation, nextLocation }) => unsaved && currentLocation.pathname !== nextLocation.pathname)
  useEffect(() => {
    if (!unsaved) return
    // A reload or a closed tab: the browser asks, in its own words.
    const ask = (event: BeforeUnloadEvent) => event.preventDefault()
    window.addEventListener('beforeunload', ask)
    return () => window.removeEventListener('beforeunload', ask)
  }, [unsaved])

  if (!base) {
    return map.isError ? (
      <LoadError error={map.error} retrying={map.isFetching} />
    ) : (
      <p className="px-4 text-muted-foreground md:px-0">Loading the floor map…</p>
    )
  }

  const room = { columns: base.columns, rows: base.rows }
  const games = everyGame(base)
  const byId = new Map(games.map((game) => [game.asset_id, game]))
  const wholeName = (assetId: string) => byId.get(assetId)?.name ?? assetId

  const preview = dragging?.over ? drop(room, placed, dragging.assetId, dragging.over) : null
  const shown = preview?.kind === 'move' ? preview.placed : placed
  const tiles = tileNames(
    Object.entries(shown).map(([asset_id, spot]) => ({
      asset_id,
      ...spot,
      name: byId.get(asset_id)?.name ?? null,
      short_name: byId.get(asset_id)?.short_name ?? null,
    })),
  )
  const refusedText = (against: string) => `Can’t move ${wholeName(against)}: it is against the wall.`

  function change(next: Placed, what: string) {
    if (!base) return
    setDraft({ base, placed: next, before: [...(draft?.before ?? []), placed] })
    setPicked(null)
    setProblem(null)
    setSaid(what)
  }

  function spots(spot: Spot): SpotView {
    // A lifted game stays in its own spot, faded, until it is let go: the
    // finger is still on that element, and the browser sends its touches to
    // it, so it must not leave the page.
    const liftedHere = dragging !== null && sameSpot(placed[dragging.assetId], spot)
    const assetId = liftedHere ? dragging.assetId : gameAt(shown, spot)
    const isTarget = dragging?.over && spotName(dragging.over) === spotName(spot)
    return {
      game:
        assetId === null
          ? null
          : {
              assetId,
              tileName: tiles.get(assetId) ?? assetId,
              spokenName: wholeName(assetId),
              // Changed as it would be saved: the drag's preview counts, so a game it pushes shows it.
              changed: !sameSpot(saved[assetId], liftedHere ? placed[assetId] : shown[assetId]),
            },
      selected: assetId !== null && assetId === picked,
      target: isTarget ? (preview?.kind === 'refused' ? 'refused' : 'drop') : null,
      pushed: preview?.kind === 'move' && assetId !== null && preview.pushed.includes(assetId),
      lifted: liftedHere,
    }
  }

  function dropped(assetId: string, over: Spot | null) {
    setDragging(null)
    if (!over) return
    const result = drop(room, placed, assetId, over)
    switch (result.kind) {
      case 'move': {
        const pushed = result.pushed.map(wholeName)
        const from = placed[assetId]
        change(
          result.placed,
          `${wholeName(assetId)} ${from ? spotName(from) : ''} → ${spotName(over)}${pushed.length ? `, pushing ${pushed.join(', ')}` : ''}.`,
        )
        break
      }
      case 'refused':
        setSaid(refusedText(result.against))
        break
      case 'nothing':
        break
      default: {
        const unknown: never = result
        throw new Error(`unknown drop: ${JSON.stringify(unknown)}`)
      }
    }
  }

  function put(game: EditorGame, spot: Spot) {
    const from = placed[game.asset_id]
    setAskingFor(null)
    change(putAt(placed, game.asset_id, spot), `${wholeName(game.asset_id)} ${from ? spotName(from) : 'put'} → ${spotName(spot)}.`)
  }

  function undo() {
    if (!draft || draft.before.length === 0) return
    setDraft({ ...draft, placed: draft.before.at(-1)!, before: draft.before.slice(0, -1) })
    setPicked(null)
    setSaid('Undone.')
  }

  function discard() {
    setDraft(null)
    setPicked(null)
    setProblem(null)
    setSaid(`Discarded ${pending.length} change${pending.length === 1 ? '' : 's'}.`)
  }

  async function save() {
    if (!base) return
    setSaving(true)
    setProblem(null)
    try {
      const response = await sendJson('PUT', '/api/v2/floor-map', { version: base.version, places: placesToSave(placed) })
      queryClient.setQueryData(FLOOR_MAP_KEY, (await response.json()) as FloorMap)
      setDraft(null)
      setSaid(`Saved. ${pending.length} change${pending.length === 1 ? '' : 's'} on the map for everyone.`)
    } catch (error) {
      setProblem(whyNotSaved(error))
    } finally {
      setSaving(false)
      setReviewing(false)
    }
  }

  function startAgainFromTheirs() {
    setDraft(null)
    setProblem(null)
    setSaid('')
    void queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY })
  }

  const status = preview?.kind === 'refused' ? refusedText(preview.against) : said
  const pickedSpot = picked ? placed[picked] : undefined

  return (
    <>
      {problem && (
        <div role="alert" className="mx-4 mb-3 flex flex-col items-start gap-2 rounded-md border border-destructive px-3 py-2 md:mx-0">
          {problem.kind === 'layout_changed' ? (
            <>
              <p className="font-medium">Someone saved the floor map since you started.</p>
              <p>Your changes are still here, but they can’t be saved over theirs.</p>
              <Button variant="outline" onClick={startAgainFromTheirs}>
                Start again from theirs
              </Button>
            </>
          ) : (
            <p className="font-medium">{problem.text}</p>
          )}
        </div>
      )}
      <p className="mb-3 px-4 text-sm text-muted-foreground md:px-0">
        Drag a game to move it; games in the way move along. Tap an empty spot to put a game there, or a game to take it off.
      </p>
      <EditorMap
        room={room}
        spots={spots}
        liftedName={dragging ? wholeName(dragging.assetId) : null}
        viewBottom={() => bar.current?.getBoundingClientRect().top ?? window.innerHeight}
        onPick={(assetId) => setPicked((was) => (was === assetId ? null : assetId))}
        onEmpty={(spot) => {
          setPicked(null)
          setAskingFor(spot)
        }}
        onDragOver={(assetId, over) => {
          setPicked(null)
          setDragging({ assetId, over })
        }}
        onDrop={dropped}
      />

      {/* Above the bottom bar, in thumb's reach: what is picked, and the draft. */}
      <div ref={bar} className="sticky bottom-(--nav-bar) z-30 mt-3 flex flex-col gap-2 border-t bg-background px-4 py-2 md:-mx-4">
        {picked && pickedSpot && (
          <div className="flex items-center gap-2 rounded-md bg-muted px-3 py-1.5">
            <p className="min-w-0 flex-1 truncate">
              <span className="font-medium">{wholeName(picked)}</span>
              <span className="text-muted-foreground"> · {spotName(pickedSpot)}</span>
            </p>
            <Button variant="outline" className="border-destructive text-destructive" onClick={() => change(takeOff(placed, picked), `${wholeName(picked)} taken off the map.`)}>
              Take off map
            </Button>
            <Button variant="ghost" onClick={() => setPicked(null)}>
              Done
            </Button>
          </div>
        )}
        <div className="flex items-center gap-2">
          {/* Its role is status: a screen reader hears each move, refusal and save as it happens. */}
          <output aria-label="Draft" className="block min-w-0 flex-1 text-sm">
            {status && <span className="block truncate">{status}</span>}
            <span className="block font-medium">{unsaved ? `${pending.length} change${pending.length === 1 ? '' : 's'}, not saved` : 'No changes'}</span>
          </output>
          <Button variant="outline" onClick={undo} disabled={!draft || draft.before.length === 0}>
            Undo
          </Button>
          <Button variant="outline" onClick={discard} disabled={!unsaved}>
            Discard
          </Button>
          <Button onClick={() => setReviewing(true)} disabled={!unsaved || saving}>
            Review
          </Button>
        </div>
      </div>

      <Sheet open={askingFor !== null} onOpenChange={(open) => !open && setAskingFor(null)}>
        {askingFor && <Picker spot={askingFor} games={games} placed={placed} onChoose={(game) => put(game, askingFor)} />}
      </Sheet>

      <Sheet open={reviewing} onOpenChange={setReviewing}>
        <SheetContent>
          <SheetTitle>
            Save {pending.length} change{pending.length === 1 ? '' : 's'}?
          </SheetTitle>
          <SheetDescription>Everyone’s floor map shows them as soon as they are saved.</SheetDescription>
          <ul className="divide-y">
            {pending.map((each) => (
              <li key={each.asset_id} className="flex justify-between gap-3 py-2">
                <span className="min-w-0 truncate font-medium">{wholeName(each.asset_id)}</span>
                <span className="whitespace-nowrap text-muted-foreground tabular-nums">{changeWhere(each)}</span>
              </li>
            ))}
          </ul>
          <div className="flex justify-end gap-2">
            <Button variant="outline" onClick={() => setReviewing(false)}>
              Keep editing
            </Button>
            <Button onClick={() => void save()} disabled={saving}>
              {saving ? 'Saving…' : 'Save'}
            </Button>
          </div>
        </SheetContent>
      </Sheet>

      <AlertDialog open={blocker.state === 'blocked'}>
        <AlertDialogContent>
          <AlertDialogTitle>Leave without saving?</AlertDialogTitle>
          <AlertDialogDescription>
            {pending.length} change{pending.length === 1 ? '' : 's'} to the floor map will be lost.
          </AlertDialogDescription>
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => blocker.reset?.()}>Keep editing</AlertDialogCancel>
            <AlertDialogAction onClick={() => blocker.proceed?.()}>Leave</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  )
}

/** Every FlipFix game, to put at an empty spot; one already on the map moves there. */
function Picker({ spot, games, placed, onChoose }: { spot: Spot; games: EditorGame[]; placed: Placed; onChoose: (game: EditorGame) => void }) {
  const [query, setQuery] = useState('')
  const wanted = query.trim().toLowerCase()
  const found = games.filter(
    (game) =>
      !wanted || [game.name, game.short_name, game.asset_id].some((text) => text?.toLowerCase().includes(wanted)),
  )
  return (
    <SheetContent className="max-h-[70dvh]">
      <SheetTitle>Put a game at {spotName(spot)}</SheetTitle>
      <SheetDescription className="sr-only">Every game in FlipFix. One already on the map moves here.</SheetDescription>
      <input
        type="search"
        aria-label="Find a game"
        placeholder="Find a game by name or asset tag"
        value={query}
        onChange={(event) => setQuery(event.target.value)}
        className="min-h-11 w-full rounded-md border border-input bg-background px-3"
      />
      {found.length === 0 ? (
        <p className="text-muted-foreground">No FlipFix game matches.</p>
      ) : (
        <ul className="divide-y">
          {found.map((game) => {
            const at = placed[game.asset_id]
            return (
              <li key={game.asset_id}>
                <button
                  type="button"
                  onClick={() => onChoose(game)}
                  className="flex min-h-12 w-full items-center gap-3 py-1.5 text-left hover:bg-muted focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
                >
                  <span className="min-w-0 flex-1">
                    <span className="block font-medium">{game.name ?? game.asset_id}</span>
                    <span className="block text-sm text-muted-foreground">{game.asset_id}</span>
                  </span>
                  <span className="text-sm whitespace-nowrap text-muted-foreground">{at ? `At ${spotName(at)}` : 'Not on the map'}</span>
                </button>
              </li>
            )
          })}
        </ul>
      )}
    </SheetContent>
  )
}

/** Why a save came to nothing, and what to do: the draft is kept either way. */
function whyNotSaved(error: unknown): SaveProblem {
  if (error instanceof ApiError && error.code === 'layout_changed') return { kind: 'layout_changed' }
  const problem = requestProblem(error)
  switch (problem.kind) {
    case 'session_ended':
      return { kind: 'other', text: 'Not saved: your session ended. Sign in again, then save.' }
    case 'not_allowed':
      return { kind: 'other', text: 'Not saved: your account can’t change the floor map.' }
    case 'answered':
      return { kind: 'other', text: `Not saved: juice answered “${problem.error.message}”.` }
    case 'unreachable':
      return { kind: 'other', text: 'Not saved: can’t reach juice. Check the connection, then save again.' }
    case 'no_answer':
      return { kind: 'other', text: 'juice didn’t answer in time, so this may or may not have saved. Reload to see the map as saved.' }
    case 'unknown':
      return { kind: 'other', text: 'Not saved: something went wrong. Save again, and report it if it keeps happening.' }
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}

function sameSpot(a: Spot | undefined, b: Spot | undefined): boolean {
  return a?.column === b?.column && a?.row === b?.row
}
