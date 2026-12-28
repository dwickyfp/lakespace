export const IS_MAC =
  typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform)

const NAMES: Record<string, string> = { '↵': 'Enter', '⌫': 'Backspace', '→': 'Right', '←': 'Left', '↑': 'Up', '↓': 'Down' }

/**
 * A shortcut written with Mac symbols, as this computer writes it: "⇧⌘↵"
 * stays on a Mac and becomes "Ctrl+Shift+Enter" elsewhere. Chords are
 * separated by a space ("⌘K ⌘\").
 */
export function shortcutLabel(keys: string, mac: boolean = IS_MAC): string {
  if (mac) return keys
  return keys
    .split(' ')
    .map((chord) => {
      const symbols = [...chord]
      const has = (symbol: string) => symbols.includes(symbol)
      const key = symbols.filter((symbol) => !'⌃⌥⇧⌘'.includes(symbol)).join('')
      // ⌘ is Ctrl off a Mac. With ⌃ as well, the binding is Ctrl and the Meta key.
      return [
        (has('⌘') || has('⌃')) && 'Ctrl',
        has('⌘') && has('⌃') && 'Meta',
        has('⌥') && 'Alt',
        has('⇧') && 'Shift',
        NAMES[key] ?? key,
      ]
        .filter(Boolean)
        .join('+')
    })
    .join(' ')
}
