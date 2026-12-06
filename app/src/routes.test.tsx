import { act, fireEvent, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { rememberSignedIn } from './api/me'
import { json, renderAt, stubServer } from './test-render'

afterEach(() => {
  vi.unstubAllGlobals()
})

// A page that reads nothing of its own, for tests whose fetch answers only as
// /me: the shell's reads are then the only ones. The hub reads the floor.
const SHELL_ONLY = '/no-such-screen'

describe('the shell', () => {
  it('offers Sign in to a visitor, with no banner', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/')
    expect(await screen.findByRole('link', { name: 'Sign in' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /^Settings/ })).not.toBeInTheDocument()
    expect(screen.queryByText(/session ended/i)).not.toBeInTheDocument()
    // The old version is for those signed in.
    expect(screen.queryByRole('link', { name: 'Old Juice version' })).not.toBeInTheDocument()
  })

  it('puts who is signed in and Sign out, last, in the gear menu', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'd@x' })),
    )
    // Any path but a real screen's: this fetch answers everything as /me.
    renderAt('/somewhere/deep')
    const gear = await screen.findByRole('button', { name: 'Settings, signed in as Dana' })
    // Only the gear shows until the menu opens.
    expect(within(screen.getByRole('banner')).queryByText('Dana')).not.toBeInTheDocument()
    await userEvent.click(gear)

    const menu = await screen.findByRole('menu')
    expect(within(menu).getByText('Dana')).toBeInTheDocument()
    const items = within(menu).getAllByRole('menuitem')
    expect(items.at(-1)).toHaveTextContent('Sign out')
    expect(items.at(-1)).toHaveAttribute('href', '/logout?next=%2Fsomewhere%2Fdeep')
    // v1, which still has usage, air and the event log; in the menu only, not the header.
    expect(within(menu).getByRole('menuitem', { name: 'Old Juice version' })).toHaveAttribute('href', '/old/')
    expect(within(screen.getByRole('banner')).queryByRole('link', { name: 'Old Juice version' })).not.toBeInTheDocument()
  })

  it('offers Edit floor map in the gear menu to someone who can control power, and to no one else', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'd@x' })))
    const { unmount } = renderAt('/somewhere/deep')
    await userEvent.click(await screen.findByRole('button', { name: /^Settings/ }))
    expect(within(await screen.findByRole('menu')).getByRole('menuitem', { name: 'Edit floor map' })).toHaveAttribute(
      'href',
      '/floor-map/edit',
    )
    unmount()

    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'authenticated', capabilities: [], name: 'Viewer', email: 'v@x' })))
    renderAt('/somewhere/deep')
    await userEvent.click(await screen.findByRole('button', { name: /^Settings/ }))
    expect(within(await screen.findByRole('menu')).queryByRole('menuitem', { name: 'Edit floor map' })).not.toBeInTheDocument()
  })

  it('forgets this browser was signed in when Sign out is chosen', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'd@x' })),
    )
    renderAt('/')
    await userEvent.click(await screen.findByRole('button', { name: /^Settings/ }))
    const signOut = within(await screen.findByRole('menu')).getByRole('menuitem', { name: 'Sign out' })
    // jsdom can't follow the link; stop it so only the click handler runs.
    signOut.addEventListener('click', (e) => e.preventDefault())
    expect(localStorage.getItem('juice.signedIn')).toBe('1')
    await userEvent.click(signOut)
    expect(localStorage.getItem('juice.signedIn')).toBeNull()
  })

  it('has Home in the bottom navigation bar on every screen', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/no-such-screen')
    const nav = await screen.findByRole('navigation', { name: 'Main' })
    expect(within(nav).getByRole('link', { name: 'Home' })).toHaveAttribute('href', '/')
    expect(within(nav).getByRole('link', { name: 'Home' })).not.toHaveAttribute('aria-current')
  })

  it('has Outlets in the bar for someone signed in, and not for a visitor', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'authenticated', capabilities: [], name: 'Dana', email: 'dana@example.org' })))
    const signedIn = renderAt('/no-such-screen')
    const nav = await screen.findByRole('navigation', { name: 'Main' })
    expect(await within(nav).findByRole('link', { name: 'Outlets' })).toHaveAttribute('href', '/outlets')
    signedIn.unmount()

    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/no-such-screen')
    const visitorNav = await screen.findByRole('navigation', { name: 'Main' })
    await screen.findByRole('link', { name: 'Sign in' })
    expect(within(visitorNav).queryByRole('link', { name: 'Outlets' })).toBeNull()
  })

  it('says loudly when a session has ended, with Sign in again', async () => {
    rememberSignedIn(true)
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/')
    expect(await screen.findByText('Your session ended. Sign in again to control games.')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Sign in again' })).toBeInTheDocument()
  })

  it('says it cannot reach juice, and Retry tries again', async () => {
    const fetchMe = vi
      .fn<typeof globalThis.fetch>()
      .mockRejectedValueOnce(new TypeError('Failed to fetch'))
      .mockResolvedValueOnce(json({ audience: 'anonymous', capabilities: [] }))
    stubServer(fetchMe)
    renderAt(SHELL_ONLY)

    expect(await screen.findByText(/can.t reach juice/i)).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('link', { name: 'Sign in' })).toBeInTheDocument()
    expect(screen.queryByText(/can.t reach juice/i)).not.toBeInTheDocument()
  })

  it('shows that a retry is under way, and keeps saying so if it fails again', async () => {
    let answer: (value: Response) => void = () => {}
    const fetchMe = vi
      .fn<typeof globalThis.fetch>()
      .mockRejectedValueOnce(new TypeError('Failed to fetch'))
      .mockImplementationOnce(() => new Promise((resolve) => (answer = resolve)))
    stubServer(fetchMe)
    renderAt(SHELL_ONLY)

    await userEvent.click(await screen.findByRole('button', { name: 'Retry' }))
    expect(await screen.findByRole('button', { name: 'Retrying…' })).toBeDisabled()
    answer(json({ error: { code: 'internal', message: 'database is locked' } }, 500))
    expect(await screen.findByText(/database is locked/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeEnabled()
  })

  it('notices a session ending without a reload, for the tablet left open all day', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      const fetchMe = vi
        .fn<typeof globalThis.fetch>()
        .mockResolvedValueOnce(json({ audience: 'control_power', capabilities: ['control_power'], name: 'Dana', email: 'd@x' }))
        .mockResolvedValue(json({ audience: 'anonymous', capabilities: [] }))
      stubServer(fetchMe)
      renderAt(SHELL_ONLY)
      expect(await screen.findByRole('button', { name: /^Settings/ })).toBeInTheDocument()

      await vi.advanceTimersByTimeAsync(5 * 60_000)
      expect(await screen.findByText(/your session ended/i)).toBeInTheDocument()
    } finally {
      vi.useRealTimers()
    }
  })

  it('shows the server’s error when juice answers with one', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ error: { code: 'internal', message: 'database is locked' } }, 500)),
    )
    renderAt(SHELL_ONLY)
    expect(await screen.findByText(/database is locked/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })

  it('takes an old /machines address, a bookmark on the tablet, to /games with its search and sort', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    const { router } = renderAt('/machines?q=mars&sort=year')
    await vi.waitFor(() => expect(router.state.location.pathname).toBe('/games'))
    expect(router.state.location.search).toBe('?q=mars&sort=year')
  })

  it('says so for an unknown page', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/no-such-screen')
    expect(await screen.findByRole('heading', { name: 'No such page' })).toBeInTheDocument()
  })

  it('goes to the top of a page when its own button in the bottom bar is tapped', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    const scrollTo = vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
    renderAt('/games?q=bl')
    const games = within(await screen.findByRole('navigation', { name: 'Main' })).getByRole('link', { name: 'Games' })
    // Opening it in another tab leaves this one where it is.
    fireEvent.click(games, { ctrlKey: true })
    fireEvent.click(games, { metaKey: true })
    fireEvent.click(games, { button: 1 })
    expect(scrollTo).not.toHaveBeenCalled()
    await userEvent.click(games)
    expect(scrollTo).toHaveBeenCalledWith(0, 0)
    scrollTo.mockRestore()
  })

  it('arrives at the top of a page tapped to, and leaves the place alone going back or opening a sheet', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    const scrollTo = vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
    const { router } = renderAt(SHELL_ONLY)
    await screen.findByRole('link', { name: 'Sign in' })
    // Arriving fresh: where the browser put it.
    expect(scrollTo).not.toHaveBeenCalled()

    await act(() => router.navigate('/elsewhere'))
    expect(scrollTo).toHaveBeenCalledExactlyOnceWith(0, 0)

    // Back: the browser puts the page back where it was.
    await act(() => router.navigate(-1))
    // The same page with a sheet open over it: the page stays put.
    await act(() => router.navigate(`${SHELL_ONLY}?game=M0001`))
    expect(scrollTo).toHaveBeenCalledOnce()
    scrollTo.mockRestore()
  })
})

describe('the states gallery', () => {
  it('renders every example', async () => {
    stubServer(vi.fn<typeof fetch>(async () => json({ audience: 'anonymous', capabilities: [] })))
    renderAt('/_states')
    expect(await screen.findByRole('heading', { name: 'States' })).toBeInTheDocument()
    expect(screen.getByText(/database is locked/)).toBeInTheDocument()
  })
})
