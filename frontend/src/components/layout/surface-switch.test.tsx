import { beforeEach, afterEach, describe, expect, it, vi } from 'vitest'
import { cdp, page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { createMemoryHistory, createRootRoute, createRoute, createRouter, Outlet, RouterProvider } from '@tanstack/react-router'
import { SidebarProvider } from '@/components/ui/sidebar'
import { TooltipProvider } from '@/components/ui/tooltip'
import { StudioSidebar } from '@/features/studio/studio-sidebar'
import { AppSidebar } from './app-sidebar'
import '@/styles/index.css'

/** The two sidebars where the app puts them: the console's at 8 px, Studio's in a page with 8 px padding. */
function app(path: string, open: boolean) {
  const root = createRootRoute({ component: () => <TooltipProvider><Outlet /></TooltipProvider> })
  const consolePage = () => <SidebarProvider defaultOpen={open}><AppSidebar /></SidebarProvider>
  const studioPage = () => (
    <div className='flex h-dvh p-2'>
      <StudioSidebar view='chat' onView={() => {}} threads={[]} activeThreadId={null} onOpenThread={() => {}} onNewChat={() => {}} open={open} onToggle={() => {}} />
    </div>
  )
  return createRouter({
    routeTree: root.addChildren([
      createRoute({ getParentRoute: () => root, path: '/', component: consolePage }),
      createRoute({ getParentRoute: () => root, path: '/workspaces', component: consolePage }),
      createRoute({ getParentRoute: () => root, path: '/studio', component: studioPage }),
    ]),
    history: createMemoryHistory({ initialEntries: [path] }),
  })
}

const rect = (slot: string) => {
  const box = document.querySelector(`[data-slot="${slot}"]`)!.getBoundingClientRect()
  return [box.x, box.y, box.width, box.height]
}

beforeEach(() => page.viewport(1440, 900))
afterEach(() => vi.restoreAllMocks())

describe('Home | Studio switch', () => {
  it.each([true, false])('is at the same place in both sidebars and moves only its thumb (open: %s)', async (open) => {
    const router = app('/', open)
    const screen = await render(<RouterProvider router={router} />)
    const home = screen.getByRole('link', { name: 'Home', exact: true })
    const studio = screen.getByRole('link', { name: 'Studio', exact: true })
    await expect.element(home).toHaveAttribute('aria-current', 'page')
    await expect.element(studio).not.toHaveAttribute('target')
    const track = rect('surface-switch')
    const thumb = rect('surface-switch-thumb')

    await studio.click()
    await expect.poll(() => router.state.location.pathname).toBe('/studio')
    // The link's own aria-current follows the address, before the new sidebar is drawn.
    await expect.element(studio).toHaveAttribute('data-active', 'true')
    await expect.element(studio).toHaveAttribute('aria-current', 'page')
    expect(rect('surface-switch')).toEqual(track)
    const moved = rect('surface-switch-thumb')
    expect(moved.slice(2)).toEqual(thumb.slice(2))
    expect(open ? moved[0] - thumb[0] : moved[1] - thumb[1]).toBe(open ? thumb[2] : thumb[3])

    await home.click()
    await expect.poll(() => router.state.location.pathname).toBe('/')
    await expect.poll(() => rect('surface-switch-thumb')).toEqual(thumb)
  })

  it('keeps Home marked on another LakeSpace page, where it is not the current page', async () => {
    const screen = await render(<RouterProvider router={app('/workspaces', true)} />)
    const home = screen.getByRole('link', { name: 'Home', exact: true })
    await expect.element(home).toHaveAttribute('data-active', 'true')
    await expect.element(home).toHaveAttribute('aria-current', 'true')
  })

  it('animates a change of app, and no other navigation', async () => {
    const start = vi.spyOn(document, 'startViewTransition')
    const router = app('/workspaces', true)
    const screen = await render(<RouterProvider router={router} />)
    await screen.getByRole('link', { name: 'Home', exact: true }).click()
    await expect.poll(() => router.state.location.pathname).toBe('/')
    expect(start).not.toHaveBeenCalled()

    await screen.getByRole('link', { name: 'Studio', exact: true }).click()
    await expect.poll(() => start.mock.calls.length).toBe(1)
    expect(start.mock.calls[0][0]).toMatchObject({ types: ['surface-to-studio'] })
  })

  it('changes at once with reduced motion', async () => {
    const session = cdp() as unknown as { send(method: string, params: unknown): Promise<unknown> }
    await session.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: 'reduce' }] })
    try {
      const start = vi.spyOn(document, 'startViewTransition')
      const screen = await render(<RouterProvider router={app('/', true)} />)
      await screen.getByRole('link', { name: 'Studio', exact: true }).click()
      await expect.poll(() => start.mock.results.length).toBe(1)
      await (start.mock.results[0].value as ViewTransition).ready
      const running = document.getAnimations().filter((item) => (item.effect as KeyframeEffect).pseudoElement?.includes('view-transition'))
      expect(running).toEqual([])
    } finally {
      await session.send('Emulation.setEmulatedMedia', { features: [{ name: 'prefers-reduced-motion', value: '' }] })
    }
  })
})
