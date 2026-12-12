import { describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import '@/styles/index.css'

/** Every ::after rule that applies only on a coarse pointer, as CSS text. */
function coarseAfterRules() {
  const found: string[] = []
  const walk = (rules: CSSRuleList, coarse: boolean) => {
    for (const rule of Array.from(rules)) {
      if (rule instanceof CSSMediaRule) walk(rule.cssRules, coarse || rule.conditionText.includes('pointer: coarse'))
      else if ('cssRules' in rule && (rule as CSSGroupingRule).cssRules?.length) walk((rule as CSSGroupingRule).cssRules, coarse)
      else if (coarse && rule instanceof CSSStyleRule && rule.selectorText.includes('tap-area') && rule.selectorText.includes('::after')) found.push(rule.cssText)
    }
  }
  for (const sheet of Array.from(document.styleSheets)) {
    try { walk(sheet.cssRules, false) } catch { /* a cross-origin sheet */ }
  }
  return found
}

describe('touch tap area (RULES 5b)', () => {
  it('is defined only for a coarse pointer, as an ::after reaching 44 × 44', () => {
    const rules = coarseAfterRules()
    expect(rules.length).toBeGreaterThan(0)
    expect(rules.join('\n')).toMatch(/position: absolute/)
    // (100% - 44px) / 2, as the browser simplifies it: half of the 44 px floor on each side
    expect(rules.join('\n')).toMatch(/inset-block: min\(0px, 50% - 22px\)/)
    expect(rules.join('\n')).toMatch(/inset-inline: min\(0px, 50% - 22px\)/)
  })

  it('is on Button and Checkbox, which are positioned for it', async () => {
    await render(
      <div className='flex gap-2'>
        <Button size='icon-sm' aria-label='Actions for orders'>⋯</Button>
        <Checkbox aria-label='Select orders' />
      </div>,
    )
    for (const name of ['Actions for orders', 'Select orders']) {
      const el = page.getByRole(name === 'Select orders' ? 'checkbox' : 'button', { name }).element()
      expect(el.classList.contains('tap-area')).toBe(true)
      expect(getComputedStyle(el).position).toBe('relative')
    }
  })

  it('leaves the control the same size with a mouse', async () => {
    await render(<Button size='icon-sm' aria-label='Actions for orders'>⋯</Button>)
    const el = page.getByRole('button', { name: 'Actions for orders' }).element()
    expect(el.getBoundingClientRect().height).toBe(22)
    expect(getComputedStyle(el, '::after').position).not.toBe('absolute')
  })
})
