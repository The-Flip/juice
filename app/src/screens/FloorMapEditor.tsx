import { useEffect, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { useBlocker, useLocation } from 'react-router'
import { ApiError, requestProblem, sendJson } from '@/api/client'
import { FLOOR_MAP_KEY, readFloorMap, useFloorMap } from '@/api/floorMap'
import { useSession } from '@/api/me'
import { useOutletChanges } from '@/api/relabels'
import { useStrips } from '@/api/strips'
import type { FloorMap, Place } from '@/api/schema'
import { EditorMap, type SpotView } from '@/components/EditorMap'
import { AfterSave, ChooseOutlet, OutletQuestionsAsked } from '@/components/SaveOutlets'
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
  keptDraft,
  movedSaid,
  placedFrom,
  placesToSave,
  putAt,
  refusedSaid,
  replace,
  replacedSaid,
  spotName,
  spotState,
  takeOff,
  type Dragging,
  type EditorGame,
  type Placed,
  type Spot,
} from '@/domain/floorEdit'
import { tileNames } from '@/domain/floorMap'
import { notPluggedIn, outletQuestions, outletSteps, stillChanging, type Arriving, type OutletChoices } from '@/domain/floorOutlets'
import { signInHref, type Session } from '@/domain/session'

/**
 * Edit floor map (`/floor-map/edit`), from the gear menu: where every game
 * stands, changed in a draft and saved by hand (docs/app-v2/floor_map.md,
 * "Editing the map"). Only for someone who can control power.
 */
export function FloorMapEditor() {
  const session = useSession()
  const here = useLocation()
  // Once open, it stays open: a session that ends mid-edit (the shell then
  // offers to sign in again) must not take the draft with it.
  const [opened, setOpened] = useState<{ actor: string | null } | null>(null)
  if (!opened && session.data?.kind === 'signed_in' && session.data.canControlPower) setOpened({ actor: session.data.actor })
  return (
    // No side margins on a phone, as on the hub: the map takes the full width,
    // and its names need every pixel of it. The text keeps its own.
    <main className="mx-auto w-full max-w-2xl py-3 md:px-4">
      <h1 className="mb-3 px-4 text-xl font-semibold md:px-0">Edit floor map</h1>
      {opened ? <Editor actor={opened.actor} /> : <NotEditing session={session.data} signIn={signInHref(here.pathname)} />}
    </main>
  )
}

/** Why there is no editor: still asking who this is, a visitor, or someone who may not edit. */
function NotEditing({ session, signIn }: { session: Session | undefined; signIn: string }) {
  switch (session?.kind) {
    case undefined:
      return null
    case 'visitor':
    case 'ended':
      return (
        <div className="flex flex-col items-start gap-3 px-4 md:px-0">
          <p>Sign in to edit the floor map.</p>
          <Button asChild>
            <a href={signIn}>Sign in</a>
          </Button>
        </div>
      )
    case 'signed_in':
      // Only someone who can't: anyone who can has the editor.
      return <p className="px-4 md:px-0">Your account can’t change the floor map.</p>
    default: {
      const unknown: never = session
      throw new Error(`unknown session: ${JSON.stringify(unknown)}`)
    }
  }
}

/** A draft: the layout it was edited from, where every game stands in it now, and each draft before, for Undo. */
interface Draft {
  base: FloorMap
  placed: Placed
  before: Placed[]
}

type SaveProblem = { kind: 'layout_changed' } | { kind: 'other'; text: string }

// The draft, kept in this tab: signing in again reloads the page, and a
// draft that went with it could never be saved. Undo's history is not kept.
const DRAFT_KEY = 'juice.floorMapDraft'

function storedDraft(actor: string | null): Draft | null {
  try {
    const kept = keptDraft(JSON.parse(sessionStorage.getItem(DRAFT_KEY) ?? 'null'), actor)
    // One with nothing left to save is no draft: the editor follows the map instead.
    return kept && changes(placedFrom(kept.base), kept.placed).length > 0 ? { ...kept, before: [] } : null
  } catch (error) {
    console.warn('juice: the floor map draft kept in this tab could not be read', error)
    return null
  }
}

/** Whether this tab will keep a draft through a reload: some browsers block storage. */
function tabKeepsDrafts(): boolean {
  try {
    sessionStorage.setItem(`${DRAFT_KEY}.check`, '1')
    sessionStorage.removeItem(`${DRAFT_KEY}.check`)
    return true
  } catch {
    return false
  }
}

function keepDraft(draft: Draft | null, actor: string | null) {
  try {
    if (draft) sessionStorage.setItem(DRAFT_KEY, JSON.stringify({ actor, base: draft.base, placed: draft.placed }))
    else sessionStorage.removeItem(DRAFT_KEY)
  } catch (error) {
    // Storage blocked: the draft lasts as long as the page, and no longer.
    console.warn('juice: the floor map draft could not be kept in this tab', error)
  }
}

/** The editor, for the person who opened it (`actor`): the draft kept in this tab is theirs. */
function Editor({ actor }: { actor: string | null }) {
  const map = useFloorMap()
  const queryClient = useQueryClient()
  // Ended mid-edit: signing in again reloads the page, and the draft is kept for after.
  const sessionEnded = useSession().data?.kind === 'ended'
  const [keeps] = useState(tabKeepsDrafts)
  // Null until the first change: until then the editor shows the map as read, and follows it.
  const [draft, setDraft] = useState<Draft | null>(() => storedDraft(actor))
  const [picked, setPicked] = useState<string | null>(null)
  // The spot the game list was opened for, and the game it is to replace there, if any.
  const [askingFor, setAskingFor] = useState<{ spot: Spot; replacing: string | null } | null>(null)
  const [reviewing, setReviewing] = useState(false)
  const [saving, setSaving] = useState(false)
  const [problem, setProblem] = useState<SaveProblem | null>(null)
  // What last happened, said in the bar: a move, a refusal, a save.
  const [said, setSaid] = useState('')
  const [dragging, setDragging] = useState<Dragging | null>(null)
  // Review's outlet answers: each arriving game's choice, and the leaving games whose outlets are not to be freed.
  const [choices, setChoices] = useState<OutletChoices>({})
  const [keepOutlets, setKeepOutlets] = useState<ReadonlySet<string>>(new Set())
  // The arriving game whose outlet Review is choosing from the list, if any.
  const [choosingFor, setChoosingFor] = useState<string | null>(null)
  // A save that took, shown in Review's sheet until Done: what it said, and
  // the games it brought on, which its outlet changes may leave unplugged.
  const [after, setAfter] = useState<{ said: string; arriving: Arriving[] } | null>(null)
  const changer = useOutletChanges()
  const stripsRead = useStrips()
  const strips = stripsRead.data?.strips
  const bar = useRef<HTMLDivElement>(null)
  useEffect(() => keepDraft(draft, actor), [draft, actor])

  const base = draft?.base ?? map.data
  const saved = base ? placedFrom(base) : {}
  const placed = draft?.placed ?? saved
  const pending = changes(saved, placed)
  const unsaved = pending.length > 0
  // What Review asks about the outlets, and the changes its answers make once the map is saved.
  // Unknown until the strips are read: Review says none will be changed.
  const questions = strips ? outletQuestions(pending, strips, (assetId) => gameName(base, assetId)) : null
  const steps = questions && strips ? outletSteps(questions, choices, keepOutlets, strips) : []
  // The last save's outlets, still changing: its sheet stays open, and leaving asks first.
  const changing = stillChanging(changer.run)
  // The map as read has moved on from the one the draft began from: someone saved.
  const movedOn = draft !== null && map.data !== undefined && map.data.version !== draft.base.version
  // To this very draft: a save of this person's that juice took after giving up on its answer.
  const landed = movedOn && map.data !== undefined && changes(placedFrom(map.data), placed).length === 0
  // To something else, with changes left that can't be saved over it.
  const theirs = unsaved && !landed && (problem?.kind === 'layout_changed' || movedOn)
  // Then the draft is done with, as though the save had answered. Set while
  // drawing, as React has a state follow a read that changed under it; it
  // happens once, since with no draft nothing has landed.
  if (landed) {
    setDraft(null)
    setProblem(null)
    resetOutletAnswers()
    // Found by a read, not by the save: no outlet is changed from here.
    setSaid(steps.length > 0 ? `${saidSaved(pending.length)} The outlets weren’t changed: Outlets’ loose ends list them.` : saidSaved(pending.length))
  }

  const blocker = useBlocker(({ currentLocation, nextLocation }) => (unsaved || changing) && currentLocation.pathname !== nextLocation.pathname)
  useEffect(() => {
    // Not when signing in again, if the draft is kept in this tab for after.
    if (!(unsaved || changing) || (unsaved && sessionEnded && keeps)) return
    // A reload or a closed tab: the browser asks, in its own words.
    const ask = (event: BeforeUnloadEvent) => event.preventDefault()
    window.addEventListener('beforeunload', ask)
    return () => window.removeEventListener('beforeunload', ask)
  }, [unsaved, changing, sessionEnded, keeps])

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

  function change(next: Placed, what: string) {
    if (!base) return
    // Moved back to where it was saved: nothing left to save, so no draft.
    setDraft(changes(saved, next).length === 0 ? null : { base, placed: next, before: [...(draft?.before ?? []), placed] })
    setPicked(null)
    setProblem(null)
    setSaid(what)
  }

  /** Review's outlet answers forgotten: the draft they were for is saved or gone. */
  function resetOutletAnswers() {
    setChoices({})
    setKeepOutlets(new Set())
    setChoosingFor(null)
  }

  /** What follows a save that took, in Review's sheet: the outlet changes, then the games left to plug in. */
  function saveTook(said: string, outletChanges: typeof steps, arriving: Arriving[]) {
    setAfter({ said, arriving })
    resetOutletAnswers()
    if (outletChanges.length > 0 && strips) changer.start(outletChanges, strips)
    else changer.clear()
  }

  /** Review's sheet closed: by Keep editing, or Done once a save's outlet changes are over. Never while they run. */
  function closeSheet() {
    if (saving || changing) return
    setReviewing(false)
    setChoosingFor(null)
    if (after) {
      setAfter(null)
      changer.clear()
    }
  }

  function spots(spot: Spot): SpotView {
    const { assetId, changed, lifted, pushed, target } = spotState({ saved, placed, dragging, preview }, spot)
    return {
      game: assetId === null ? null : { assetId, tileName: tiles.get(assetId) ?? assetId, spokenName: wholeName(assetId), changed },
      selected: assetId !== null && assetId === picked,
      target,
      pushed,
      lifted,
    }
  }

  function dropped(assetId: string, over: Spot | null) {
    setDragging(null)
    if (!over) return
    const result = drop(room, placed, assetId, over)
    switch (result.kind) {
      case 'move':
        change(result.placed, movedSaid(wholeName, assetId, placed[assetId], over, result.pushed))
        break
      case 'refused':
        setSaid(refusedSaid(wholeName, result.against))
        break
      case 'nothing':
        break
      default: {
        const unknown: never = result
        throw new Error(`unknown drop: ${JSON.stringify(unknown)}`)
      }
    }
  }

  function put(game: EditorGame, asked: { spot: Spot; replacing: string | null }) {
    setAskingFor(null)
    const { spot, replacing } = asked
    // The list was opened on a spot; someone else's save may have changed it since.
    const there = gameAt(placed, spot)
    if (replacing !== null) {
      if (there !== replacing) setSaid(`${wholeName(replacing)} isn’t at ${spotName(spot)} now.`)
      else change(replace(placed, replacing, game.asset_id), replacedSaid(wholeName, replacing, game.asset_id, spot))
      return
    }
    if (there === game.asset_id) {
      setSaid(`${wholeName(there)} is at ${spotName(spot)} already.`)
      return
    }
    if (there !== null) {
      setSaid(`${spotName(spot)} is taken now, by ${wholeName(there)}.`)
      return
    }
    change(putAt(placed, game.asset_id, spot), movedSaid(wholeName, game.asset_id, placed[game.asset_id], spot, []))
  }

  function undo() {
    if (!draft || draft.before.length === 0) return
    const back = draft.before.at(-1)!
    // Undone to nothing left to save ends the draft; a draft kept in the tab before this one began is not that.
    setDraft(changes(saved, back).length === 0 ? null : { ...draft, placed: back, before: draft.before.slice(0, -1) })
    setPicked(null)
    setSaid('Undone.')
  }

  function discard() {
    setDraft(null)
    setPicked(null)
    setProblem(null)
    resetOutletAnswers()
    setSaid(`Discarded ${pending.length} change${pending.length === 1 ? '' : 's'}.`)
  }

  async function save() {
    if (!base) return
    setSaving(true)
    setProblem(null)
    const savedSaid = saidSaved(pending.length)
    const outletChanges = steps
    const arriving = questions?.arriving ?? []
    try {
      const response = await sendJson('PUT', '/api/v2/floor-map', { version: base.version, places: placesToSave(placed) })
      const answer = (await response.json()) as FloorMap
      // Shown at once as saved, unless a newer map was read while the save was
      // on its way; and read again either way, so the map ends as the server
      // holds it. A version names a layout's contents, so a layout put back as
      // it was while the answer was out reads as unchanged here: only a read
      // after the answer can tell.
      const held = queryClient.getQueryData<FloorMap>(FLOOR_MAP_KEY)
      if (!held || held.version === base.version) queryClient.setQueryData(FLOOR_MAP_KEY, answer)
      void queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY })
      setDraft(null)
      setSaid(savedSaid)
      saveTook(savedSaid, outletChanges, arriving)
    } catch (error) {
      const problem = requestProblem(error)
      // Asked again, so the shell's banner offers to sign in again; the draft is kept for after.
      if (problem.kind === 'session_ended') void queryClient.invalidateQueries({ queryKey: ['me'] })
      if (problem.kind !== 'no_answer') {
        // Read again, so a save of this person's that juice took late (`landed`) is known as theirs.
        if (error instanceof ApiError && error.code === 'layout_changed') void queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY })
        setProblem(whyNotSaved(error))
        return
      }
      // No answer in time: it may have landed. The map says whether it did,
      // rather than a save tried again being refused as someone else's.
      try {
        const now = await queryClient.fetchQuery({ queryKey: FLOOR_MAP_KEY, queryFn: ({ signal }) => readFloorMap(signal), staleTime: 0 })
        if (changes(placedFrom(now), placed).length === 0) {
          setDraft(null)
          setSaid(savedSaid)
          saveTook(savedSaid, outletChanges, arriving)
        } else {
          setProblem({
            kind: 'other',
            text: 'juice didn’t answer in time, and the map doesn’t show the changes yet. They may still be saved; if not, save again.',
          })
        }
      } catch {
        setProblem({ kind: 'other', text: 'juice didn’t answer in time, and the map can’t be read to see whether it saved. Reload to check.' })
      }
    } finally {
      setSaving(false)
      setReviewing(false)
    }
  }

  function startAgainFromTheirs() {
    setDraft(null)
    setProblem(null)
    setSaid('')
    resetOutletAnswers()
    void queryClient.invalidateQueries({ queryKey: FLOOR_MAP_KEY })
  }

  const status = preview?.kind === 'refused' ? refusedSaid(wholeName, preview.against) : said
  // Where each game stands in the draft, for the outlets nearest a game Review is plugging in.
  const draftPlaces: Place[] = Object.entries(placed).map(([asset_id, spot]) => ({ asset_id, name: wholeName(asset_id), short_name: null, ...spot }))
  const choosing = choosingFor ? questions?.arriving.find((game) => game.assetId === choosingFor) : undefined
  const pickedSpot = picked ? placed[picked] : undefined

  return (
    <>
      {(theirs || problem) && (
        <div role="alert" className="mx-4 mb-3 flex flex-col items-start gap-2 rounded-md border border-destructive px-3 py-2 md:mx-0">
          {theirs ? (
            <>
              <p className="font-medium">Someone saved the floor map since you started.</p>
              <p>Your changes are still here, but they can’t be saved over theirs.</p>
              <Button variant="outline" onClick={startAgainFromTheirs}>
                Start again from theirs
              </Button>
            </>
          ) : (
            problem?.kind === 'other' && <p className="font-medium">{problem.text}</p>
          )}
        </div>
      )}
      {unsaved && !keeps && (
        // A status, so a screen reader hears it when the first change brings it up.
        <output className="mx-4 mb-3 block rounded-md bg-notice px-3 py-2 text-sm text-notice-foreground md:mx-0">
          This browser won’t keep these changes if the page reloads. Save them before signing in again or leaving.
        </output>
      )}
      <p className="mb-3 px-4 text-sm text-muted-foreground md:px-0">
        Drag a game to move it; games in the way move along. Tap an empty spot to put a game there, or a game to replace it or take it off.
      </p>
      <EditorMap
        room={room}
        spots={spots}
        liftedName={dragging ? wholeName(dragging.assetId) : null}
        viewBottom={() => bar.current?.getBoundingClientRect().top ?? window.innerHeight}
        onPick={(assetId) => setPicked((was) => (was === assetId ? null : assetId))}
        onEmpty={(spot) => {
          setPicked(null)
          setAskingFor({ spot, replacing: null })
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
          // The game's name on a line of its own: three buttons beside it leave a phone no room for it.
          <div className="flex flex-wrap items-center gap-2 rounded-md bg-muted px-3 py-1.5">
            <p className="w-full truncate">
              <span className="font-medium">{wholeName(picked)}</span>
              <span className="text-muted-foreground"> · {spotName(pickedSpot)}</span>
            </p>
            <Button variant="outline" onClick={() => setAskingFor({ spot: pickedSpot, replacing: picked })}>
              Replace…
            </Button>
            <Button variant="outline" className="border-destructive text-destructive" onClick={() => change(takeOff(placed, picked), `${wholeName(picked)} taken off the map.`)}>
              Take off map
            </Button>
            <Button variant="ghost" className="ml-auto" onClick={() => setPicked(null)}>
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
          <Button onClick={() => setReviewing(true)} disabled={!unsaved || saving || theirs}>
            Review
          </Button>
        </div>
      </div>

      <Sheet open={askingFor !== null} onOpenChange={(open) => !open && setAskingFor(null)}>
        {askingFor && (
          <Picker
            spot={askingFor.spot}
            replacing={askingFor.replacing && wholeName(askingFor.replacing)}
            games={games.filter((game) => game.asset_id !== askingFor.replacing)}
            placed={placed}
            onChoose={(game) => put(game, askingFor)}
          />
        )}
      </Sheet>

      {/* Held open while saving, and after, while the outlets change: the map stays still behind it, and the bar beneath can't be tapped. */}
      <Sheet open={reviewing || after !== null} onOpenChange={(open) => open || closeSheet()}>
        <SheetContent className="max-h-[85svh]" closable={!saving && !changing}>
          {after ? (
            <>
              <SheetTitle>Saved</SheetTitle>
              <SheetDescription className="sr-only">The floor map is saved; its outlet changes follow.</SheetDescription>
              <AfterSave said={after.said} run={changer.run} plugIn={notPluggedIn(after.arriving, changer.run)} onDone={closeSheet} />
            </>
          ) : (
            <>
              <SheetTitle>
                Save {pending.length} change{pending.length === 1 ? '' : 's'}?
              </SheetTitle>
              <SheetDescription>Everyone’s floor map shows them as soon as they are saved.</SheetDescription>
              {choosing && questions && strips ? (
                <ChooseOutlet
                  game={choosing}
                  questions={questions}
                  choices={choices}
                  strips={strips}
                  places={draftPlaces}
                  onChoose={(plugId) => {
                    setChoices((was) => ({ ...was, [choosing.assetId]: { kind: 'outlet', plugId } }))
                    setChoosingFor(null)
                  }}
                  onBack={() => setChoosingFor(null)}
                />
              ) : (
                <>
                  <ul className="divide-y">
                    {pending.map((each) => (
                      <li key={each.asset_id} className="flex justify-between gap-3 py-2">
                        <span className="min-w-0 truncate font-medium">{wholeName(each.asset_id)}</span>
                        <span className="whitespace-nowrap text-muted-foreground tabular-nums">{changeWhere(each)}</span>
                      </li>
                    ))}
                  </ul>
                  {stripsRead.isPending && <p className="text-muted-foreground">Reading the outlets…</p>}
                  {!strips && stripsRead.isError && (
                    <p className="font-medium">The outlets can’t be read, so none will be changed. Change them from Outlets after saving.</p>
                  )}
                  {questions && strips && (
                    <OutletQuestionsAsked
                      questions={questions}
                      choices={choices}
                      keep={keepOutlets}
                      strips={strips}
                      disabled={saving}
                      onChoose={(assetId, choice) => setChoices((was) => ({ ...was, [assetId]: choice }))}
                      onKeep={(assetId, kept) =>
                        setKeepOutlets((was) => {
                          const next = new Set(was)
                          if (kept) next.add(assetId)
                          else next.delete(assetId)
                          return next
                        })
                      }
                      onAnother={setChoosingFor}
                    />
                  )}
                  <div className="flex justify-end gap-2">
                    <Button variant="outline" onClick={closeSheet} disabled={saving}>
                      Keep editing
                    </Button>
                    {/* Not until the outlets are read, or known not to be: Review's questions come from them. */}
                    <Button onClick={() => void save()} disabled={saving || stripsRead.isPending}>
                      {saving ? 'Saving…' : 'Save'}
                    </Button>
                  </div>
                </>
              )}
            </>
          )}
        </SheetContent>
      </Sheet>

      <AlertDialog open={blocker.state === 'blocked'}>
        <AlertDialogContent>
          {changing ? (
            <>
              <AlertDialogTitle>Leave while outlets are changing?</AlertDialogTitle>
              <AlertDialogDescription>The one changing now finishes, but no more are changed after it.</AlertDialogDescription>
            </>
          ) : (
            <>
              <AlertDialogTitle>Leave without saving?</AlertDialogTitle>
              <AlertDialogDescription>
                {pending.length} change{pending.length === 1 ? '' : 's'} to the floor map will be lost.
              </AlertDialogDescription>
            </>
          )}
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => blocker.reset?.()}>Keep editing</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                // Gone, as the dialog said: not kept in this tab to come back next time.
                if (unsaved) keepDraft(null, actor)
                blocker.proceed?.()
              }}
            >
              Leave
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </>
  )
}

/** Every FlipFix game, to put at a spot, or in place of the game `replacing` there; one already on the map moves there. */
function Picker({
  spot,
  replacing,
  games,
  placed,
  onChoose,
}: {
  spot: Spot
  replacing: string | null
  games: EditorGame[]
  placed: Placed
  onChoose: (game: EditorGame) => void
}) {
  const [query, setQuery] = useState('')
  const wanted = query.trim().toLowerCase()
  const found = games.filter(
    (game) =>
      !wanted || [game.name, game.short_name, game.asset_id].some((text) => text?.toLowerCase().includes(wanted)),
  )
  return (
    <SheetContent className="max-h-[70dvh]">
      <SheetTitle>{replacing ? `Replace ${replacing} with…` : `Put a game at ${spotName(spot)}`}</SheetTitle>
      <SheetDescription className={replacing ? 'text-sm text-muted-foreground' : 'sr-only'}>
        {replacing ? `The game chosen goes to ${spotName(spot)}, and ${replacing} comes off the map. One already on the map moves there.` : 'Every game in FlipFix. One already on the map moves here.'}
      </SheetDescription>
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

/** A game's whole name in the layout, the asset tag for one FlipFix hasn't named. */
function gameName(base: FloorMap | undefined, assetId: string): string {
  const game = base?.places.find((each) => each.asset_id === assetId) ?? base?.unplaced.find((each) => each.asset_id === assetId)
  return game?.name ?? assetId
}

function saidSaved(count: number): string {
  return `Saved. ${count} change${count === 1 ? '' : 's'} on the map for everyone.`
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
    // Not reached from save(), which reads the map first to see whether it landed; here so every problem has words.
    case 'no_answer':
      return { kind: 'other', text: 'juice didn’t answer in time, so the changes may or may not be saved.' }
    case 'unknown':
      return { kind: 'other', text: 'Not saved: something went wrong. Save again, and report it if it keeps happening.' }
    default: {
      const unknown: never = problem
      throw new Error(`unknown problem: ${JSON.stringify(unknown)}`)
    }
  }
}
