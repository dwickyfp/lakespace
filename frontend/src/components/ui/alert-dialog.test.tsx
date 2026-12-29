import { useState } from 'react'
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, render } from 'vitest-browser-react'
import { page } from 'vitest/browser'
import '@/styles/index.css'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogTitle,
} from './alert-dialog'
import { Button } from './button'

function Confirm() {
  const [open, setOpen] = useState(false)
  const [confirmed, setConfirmed] = useState(0)
  return (
    <>
      <Button onClick={() => setOpen(true)}>Review</Button>
      <p>{confirmed} confirmed</p>
      <AlertDialog open={open} onOpenChange={setOpen}>
        <AlertDialogContent>
          <AlertDialogTitle>Apply changes?</AlertDialogTitle>
          <AlertDialogDescription>Review before applying.</AlertDialogDescription>
          <AlertDialogCancel>Cancel</AlertDialogCancel>
          <AlertDialogAction onClick={() => setConfirmed(count => count + 1)}>
            Apply
          </AlertDialogAction>
        </AlertDialogContent>
      </AlertDialog>
    </>
  )
}

function Confirmation({ placement }: { placement?: 'anchored' | 'center' }) {
  return (
    <AlertDialog open>
      <AlertDialogContent placement={placement}>
        <AlertDialogTitle>Delete role?</AlertDialogTitle>
        <AlertDialogDescription>The role loses its grants.</AlertDialogDescription>
      </AlertDialogContent>
    </AlertDialog>
  )
}

const content = () => document.querySelector('[data-slot=alert-dialog-content]')!

describe('AlertDialogContent', () => {
  afterEach(async () => {
    await cleanup()
  })

  it('opens 120 px from the top on a wide screen, as every dialog does', async () => {
    await page.viewport(1440, 900)
    await render(<Confirmation />)
    await expect.poll(() => Math.round(content().getBoundingClientRect().top)).toBe(120)
  })

  it('can still be centred', async () => {
    await page.viewport(1440, 900)
    await render(<Confirmation placement='center' />)
    await expect
      .poll(() => {
        const rect = content().getBoundingClientRect()
        return Math.round(rect.top + rect.height / 2)
      })
      .toBe(450)
  })

  it('accepts an action immediately after cancelling and reopening', async () => {
    const screen = await render(<Confirm />)
    const review = screen.getByRole('button', { name: 'Review' })
    await review.click()
    await page.getByRole('button', { name: 'Cancel' }).click()
    await review.click()
    await page.getByRole('button', { name: 'Apply' }).click()
    await expect.element(screen.getByText('1 confirmed')).toBeVisible()
  })
})
