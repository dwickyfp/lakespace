import { describe, expect, it } from 'vitest'
import { shortcutLabel } from './shortcut'

describe('shortcutLabel', () => {
  it('keeps the symbols on a Mac', () => {
    expect(shortcutLabel('⇧⌘↵', true)).toBe('⇧⌘↵')
  })

  it.each([
    ['⌘K', 'Ctrl+K'],
    ['⇧⌘↵', 'Ctrl+Shift+Enter'],
    ['⇧⌥F', 'Alt+Shift+F'],
    ['⌘K ⌘\\', 'Ctrl+K Ctrl+\\'],
    ['⌘K W', 'Ctrl+K W'],
    ['⌃⌘→', 'Ctrl+Meta+Right'],
    ['⌘F2', 'Ctrl+F2'],
    ['F2', 'F2'],
    ['⌫', 'Backspace'],
  ])('writes %s as %s elsewhere', (keys, label) => {
    expect(shortcutLabel(keys, false)).toBe(label)
  })
})
