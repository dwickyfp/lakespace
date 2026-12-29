import { vi } from 'vitest'
import {
  businessMapStyle,
  PUBLIC_3D_STYLE,
  PUBLIC_MAP_STYLES,
} from '@/features/studio/intelligent-ui/map-style'

// Keep real MapLibre, camera transitions and layer loading. Serve the
// repository's own overview for the two public street style requests so
// interaction tests do not depend on a remote tile service.
export function stubMapStyles() {
  const fetch = window.fetch.bind(window)
  const street = new Set(Object.values(PUBLIC_MAP_STYLES))
  const threeD = vi.fn<() => Promise<Response>>(() =>
    Promise.reject(new TypeError('Unexpected 3D style request')),
  )
  vi.spyOn(window, 'fetch').mockImplementation((input, init) => {
    const url = input instanceof Request ? input.url : String(input)
    if (street.has(url)) return Promise.resolve(Response.json(businessMapStyle()))
    if (url.startsWith(PUBLIC_3D_STYLE)) return threeD()
    return fetch(input, init)
  })
  return threeD
}
