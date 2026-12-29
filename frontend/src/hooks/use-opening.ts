import { useState } from 'react'

/**
 * A number that grows each time a controlled `open` turns true. Radix Dialog
 * 1.3.3 and later leave a dialog hidden from the accessibility tree and from
 * pointer events when it is opened again while its last opening is still
 * closing, so each controlled opening mounts a fresh dialog.
 */
export function useOpening(open: boolean | undefined) {
  const [was, setWas] = useState(open)
  const [opening, setOpening] = useState(0)
  if (open !== was) {
    setWas(open)
    if (open) setOpening(count => count + 1)
  }
  return opening
}
