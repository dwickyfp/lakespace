import { useState } from 'react'
import { afterEach, describe, expect, it } from 'vitest'
import { cleanup, render } from 'vitest-browser-react'
import { page } from 'vitest/browser'
import '@/styles/index.css'
import { Button } from './button'
import { Dialog, DialogContent, DialogDescription, DialogTitle } from './dialog'

function Note() {
  const [open, setOpen] = useState(false)
  const [notes, setNotes] = useState<string[]>([])
  return (
    <>
      <Button onClick={() => setOpen(true)}>Write</Button>
      <p>{notes.length} notes</p>
      <Dialog open={open} onOpenChange={setOpen}>
        <DialogContent>
          <DialogTitle>Write a note</DialogTitle>
          <DialogDescription>One line.</DialogDescription>
          <textarea aria-label='Note' />
          <Button onClick={() => { setNotes(list => [...list, 'note']); setOpen(false) }}>Add</Button>
        </DialogContent>
      </Dialog>
    </>
  )
}

describe('Dialog', () => {
  afterEach(async () => {
    await cleanup()
  })

  it('opens again at once after it closes, ready to type in', async () => {
    const screen = await render(<Note />)
    await screen.getByRole('button', { name: 'Write' }).click()
    await page.getByRole('textbox', { name: 'Note' }).fill('first')
    await page.getByRole('button', { name: 'Add' }).click()
    // Opened again while the first dialog may still be closing.
    await screen.getByRole('button', { name: 'Write' }).click()
    await page.getByRole('textbox', { name: 'Note' }).fill('second')
    await page.getByRole('button', { name: 'Add' }).click()
    await expect.element(screen.getByText('2 notes')).toBeVisible()
  })
})
