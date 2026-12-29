import { afterEach, describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { ThemeProvider, useTheme } from './theme-provider'

/** A controllable `(prefers-color-scheme: dark)`: flip it to act like the OS setting changing. */
function fakeSystemScheme(initialDark: boolean) {
  let dark = initialDark
  const listeners = new Set<() => void>()
  const real = window.matchMedia.bind(window)
  vi.spyOn(window, 'matchMedia').mockImplementation((query: string) => {
    if (!query.includes('prefers-color-scheme: dark')) return real(query)
    return {
      get matches() { return dark },
      media: query,
      onchange: null,
      addEventListener: (_: string, fn: () => void) => listeners.add(fn),
      removeEventListener: (_: string, fn: () => void) => listeners.delete(fn),
      addListener: () => {},
      removeListener: () => {},
      dispatchEvent: () => true,
    } as unknown as MediaQueryList
  })
  return (next: boolean) => { dark = next; listeners.forEach((fn) => fn()) }
}

function Probe() {
  const { resolvedTheme } = useTheme()
  return <output aria-label='Resolved theme'>{resolvedTheme}</output>
}

describe('ThemeProvider with the System theme', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    document.cookie = 'vite-ui-theme=; max-age=0; path=/'
    document.documentElement.classList.remove('light', 'dark')
  })

  it('follows the OS setting while the page is open, not only on load', async () => {
    const setSystemDark = fakeSystemScheme(true)
    await render(<ThemeProvider defaultTheme='system'><Probe /></ThemeProvider>)
    const resolved = page.getByRole('status', { name: 'Resolved theme' })
    await expect.element(resolved).toMatchTextContent('dark')
    expect(document.documentElement.classList.contains('dark')).toBe(true)

    // The OS switches to light: consumers such as the SQL editor must see it too.
    setSystemDark(false)
    await expect.element(resolved).toMatchTextContent('light')
    expect(document.documentElement.classList.contains('light')).toBe(true)
    expect(document.documentElement.classList.contains('dark')).toBe(false)
  })
})
