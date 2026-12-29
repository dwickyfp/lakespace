import { describe, expect, it } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { Search } from 'lucide-react'
import { ButtonGroup } from '@/components/ui/button-group'
import { Button } from '@/components/ui/button'
import { Empty, EmptyMedia, EmptyTitle } from '@/components/ui/empty'
import { Field, FieldDescription, FieldError, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { InputGroup, InputGroupAddon, InputGroupInput } from '@/components/ui/input-group'
import { Kbd } from '@/components/ui/kbd'
import { Spinner } from '@/components/ui/spinner'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import '@/styles/index.css'

/** The shadcn/ui parts keep the LakeSpace kit's measured sizes (SPEC.md). */
const box = (element: Element) => element.getBoundingClientRect()
const style = (element: Element) => getComputedStyle(element)

describe('shadcn parts in the LakeSpace kit', () => {
  it('Kbd is the SPEC Kbd: 16 high, radius 5, Caption', async () => {
    await render(<Kbd>⌘K</Kbd>)
    const kbd = page.getByText('⌘K').element()
    expect(box(kbd).height).toBe(16)
    expect(style(kbd).borderRadius).toBe('5px')
    expect(style(kbd).fontSize).toBe('11px')
  })

  it('Input group is the SPEC Input (26) and, as a form field, 28', async () => {
    await render(
      <div className='flex w-[240px] flex-col gap-2'>
        <InputGroup data-testid='search'>
          <InputGroupAddon><Search /></InputGroupAddon>
          <InputGroupInput aria-label='Search' placeholder='Search' />
        </InputGroup>
        <InputGroup size='field' data-testid='field'>
          <InputGroupInput aria-label='Name' />
        </InputGroup>
      </div>,
    )
    expect(box(page.getByTestId('search').element()).height).toBe(26)
    expect(box(page.getByTestId('field').element()).height).toBe(28)
    const icon = page.getByTestId('search').element().querySelector('svg')!
    expect(box(icon).width).toBe(13)
  })

  it('a segment is 22 high and the on segment is white with Caption/Medium', async () => {
    await render(
      <ToggleGroup type='single' defaultValue='active' aria-label='Status'>
        <ToggleGroupItem value='active'>Active</ToggleGroupItem>
        <ToggleGroupItem value='done'>Done</ToggleGroupItem>
      </ToggleGroup>,
    )
    const on = page.getByRole('radio', { name: 'Active' }).element()
    const off = page.getByRole('radio', { name: 'Done' }).element()
    expect(box(on).height).toBe(22)
    expect(style(on).fontWeight).toBe('500')
    expect(style(off).fontWeight).toBe('400')
    expect(style(on).backgroundColor).not.toBe(style(off).backgroundColor)
  })

  it('a size override on a segment wins over the Caption style', async () => {
    await render(
      <ToggleGroup type='single' defaultValue='table' aria-label='Show rows as'>
        <ToggleGroupItem value='table' className='h-[38px] text-[14px] leading-5 data-[state=on]:text-[14px]'>Table</ToggleGroupItem>
      </ToggleGroup>,
    )
    const item = page.getByRole('radio', { name: 'Table' }).element()
    expect(box(item).height).toBe(38)
    expect(style(item).fontSize).toBe('14px')
  })

  it('Field puts a Caption label 6 px over a 28 px control, and errors in danger', async () => {
    await render(
      <Field data-invalid='true' className='w-[280px]'>
        <FieldLabel htmlFor='subject'>Subject line</FieldLabel>
        <Input id='subject' aria-invalid='true' />
        <FieldDescription>Shown in the inbox.</FieldDescription>
        <FieldError>Write a subject line.</FieldError>
      </Field>,
    )
    const label = page.getByText('Subject line', { exact: true }).element()
    const input = page.getByRole('textbox').element()
    expect(box(input).height).toBe(28)
    expect(Math.round(box(input).top - box(label).bottom)).toBe(6)
    expect(style(label).fontSize).toBe('11px')
    await expect.element(page.getByRole('alert')).toMatchTextContent('Write a subject line.')
  })

  it('Empty draws the 36 px tile and a Title/Section heading', async () => {
    await render(
      <Empty>
        <EmptyMedia variant='icon' data-testid='tile'><Search /></EmptyMedia>
        <EmptyTitle>No automations yet</EmptyTitle>
      </Empty>,
    )
    expect(box(page.getByTestId('tile').element()).height).toBe(36)
    expect(style(page.getByText('No automations yet').element()).fontWeight).toBe('500')
  })

  it('Button group joins 26 px buttons with square inner corners', async () => {
    await render(
      <ButtonGroup aria-label='Run'>
        <Button>Run</Button>
        <Button variant='secondary'>More</Button>
      </ButtonGroup>,
    )
    const run = page.getByRole('button', { name: 'Run' }).element()
    const more = page.getByRole('button', { name: 'More' }).element()
    expect(box(run).height).toBe(26)
    expect(style(run).borderTopRightRadius).toBe('0px')
    expect(style(more).borderTopLeftRadius).toBe('0px')
    expect(style(more).borderLeftWidth).toBe('0px')
  })

  it('Spinner is a 14 px status', async () => {
    await render(<Spinner aria-label='Loading rows' />)
    const spinner = page.getByRole('status', { name: 'Loading rows' }).element()
    expect(box(spinner).width).toBe(14)
  })
})
