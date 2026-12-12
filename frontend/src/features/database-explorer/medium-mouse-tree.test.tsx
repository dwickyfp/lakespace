import { afterEach, describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { SidebarProvider } from '@/components/ui/sidebar'
import { useAuthStore } from '@/stores/auth-store'
import { DatabaseExplorerPage } from './index'
import '@/styles/index.css'

vi.mock('@tanstack/react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@tanstack/react-router')>()),
  Link: ({ children, ...props }: { children?: React.ReactNode }) => <a {...(props as object)}>{children}</a>,
  useNavigate: () => vi.fn(),
  useSearch: () => ({}),
}))

// The selected catalog's own page is not under test here.
vi.mock('./external-catalog', () => ({ ExternalCatalog: () => null }))

function json(body: unknown) {
  return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } })
}

/**
 * A 640–1023 px window used with a mouse keeps the catalog tree (the desktop
 * sidebar). The drill-down list with › rows is the touch tablet's layout.
 */
describe('Database Explorer in a tablet-width window with a mouse', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    useAuthStore.getState().auth.setUser(null)
  })

  it('shows the catalog tree, not the drill-down list', async () => {
    await page.viewport(800, 900)
    useAuthStore.getState().auth.setUser({ username: 'alice', roles: ['ANALYST'], activeRole: 'ANALYST' } as never)
    vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = String(input)
      if (url.includes('/explorer/catalogs')) {
        return json({ catalogs: [
          { name: 'lake', type: 'iceberg', comment: null, databases: ['sales'] },
          { name: 'qa_lakespace', type: 'iceberg', comment: null, databases: [] },
        ] })
      }
      return new Response('{"detail":"not in this test"}', { status: 404, headers: { 'Content-Type': 'application/json' } })
    })
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const screen = await render(
      <QueryClientProvider client={client}>
        <SidebarProvider>
          <DatabaseExplorerPage />
        </SidebarProvider>
      </QueryClientProvider>,
    )

    // The desktop sidebar is an <aside>; the touch drill list is a <nav>.
    await expect.element(page.getByRole('complementary', { name: 'Catalogs' })).toBeVisible()
    expect(document.querySelector('nav[aria-label="Catalogs"]')).toBeNull()
    await expect.element(page.getByText('qa_lakespace')).toBeVisible()
    await screen.unmount()
    client.clear()
  })
})
