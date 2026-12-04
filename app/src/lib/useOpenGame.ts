import { useCallback, useEffect, useRef } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router'

/** What the hub puts in the navigation's state when it opens a sheet. */
const OPENED_HERE = { sheet: 'opened' } as const

/**
 * Whether the hub opened this sheet itself, so closing it goes back a step
 * (and the phone's back gesture does the same). One that came with the
 * address, from a link, is closed by taking the game out of the address:
 * going back would leave the app.
 */
export function openedHere(state: unknown): boolean {
  return typeof state === 'object' && state !== null && 'sheet' in state && state.sheet === OPENED_HERE.sheet
}

export interface OpenGame {
  game: string | null
  open: (assetId: string) => void
  close: () => void
  forget: () => void
}

/**
 * Which game's sheet is open, kept in the address (`?game=M0018`): the phone's
 * back gesture closes it, and coming back from the game's page finds it open.
 */
export function useOpenGame(): OpenGame {
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const { state, key } = useLocation()
  // The history entry a close has already gone back from: a second close
  // before the address changes (two Escapes) must not go back twice.
  const closedFrom = useRef<string | null>(null)
  // Cleared on reaching any entry, so one come back to by going forward can close again.
  useEffect(() => {
    closedFrom.current = null
  }, [key])
  // Back from a sheet, the browser would put the page back where it was when
  // the sheet opened. It is left where it is instead: the hub's entry says so
  // while a sheet opened from it is up (see `open`). Every entry reached is
  // set back at once, the sheet's own included (a new entry copies the one
  // before), so other pages' back still finds its place.
  const sheetUp = params.has('game')
  useEffect(() => {
    window.history.scrollRestoration = 'auto'
  }, [key])
  const forget = useCallback(() => navigate({ search: '' }, { replace: true }), [navigate])
  return {
    game: params.get('game'),
    // Another game while one is open takes its place: back still goes to the hub.
    open: (assetId: string) => {
      if (!sheetUp) window.history.scrollRestoration = 'manual'
      navigate(
        { search: `?${new URLSearchParams({ game: assetId })}` },
        sheetUp ? { replace: true, state } : { state: OPENED_HERE },
      )
    },
    // Opened here: back a step, as the back gesture would. Opened by a link or a
    // reload of one: the game out of the address, staying on the hub.
    close: () => {
      if (closedFrom.current === key) return
      closedFrom.current = key
      if (openedHere(state)) navigate(-1)
      else forget()
    },
    forget,
  }
}
