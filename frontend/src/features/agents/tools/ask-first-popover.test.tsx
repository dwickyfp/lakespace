import { afterEach, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-react'
import { userEvent } from 'vitest/browser'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { api } from '@/lib/api-client'
import { toolPoliciesApi, type ToolPolicy } from '../api'
import { AskFirstCell } from './ask-first-popover'
import '@/styles/index.css'

const policy: ToolPolicy = {
  tool_key: 'mcp:t-write',
  allowed: true,
  ask_mode: 'every_time',
  approver_roles: ['ANALYST'],
}

const screens: Awaited<ReturnType<typeof render>>[] = []

afterEach(async () => {
  for (const screen of screens.splice(0)) await screen.unmount()
  vi.restoreAllMocks()
})

async function mount() {
  vi.spyOn(api, 'get').mockResolvedValue({ roles: ['ANALYST', 'FINANCE_ETL', 'OPS_ADMIN'] })
  const set = vi.spyOn(toolPoliciesApi, 'set').mockResolvedValue(policy)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const screen = await render(
    <QueryClientProvider client={client}>
      <AskFirstCell
        toolKey='mcp:t-write'
        name='create_issue'
        description='Open an issue'
        label='Yes'
        policy={policy}
        defaultMode='every_time'
        allowed
        editable
      />
    </QueryClientProvider>
  )
  screens.push(screen)
  await screen.getByRole('button', { name: 'Ask first for create_issue: Yes' }).click()
  return { screen, set }
}

it('adds an approver role picked from the role menu', async () => {
  const { screen, set } = await mount()
  await screen.getByRole('button', { name: 'Role' }).click()
  const picker = screen.getByRole('combobox', { name: 'Add a role that may approve' })
  await expect.element(picker).toHaveFocus()
  await expect.element(picker).toMatchTextContent('Choose a role')
  await picker.click()
  // Roles already approving are not offered again.
  await expect.element(screen.getByRole('option', { name: 'ANALYST' })).not.toBeInTheDocument()
  await screen.getByRole('option', { name: 'FINANCE_ETL' }).click()

  await expect.poll(() => set.mock.calls.length).toBe(1)
  expect(set).toHaveBeenCalledWith('mcp:t-write', {
    allowed: true,
    ask_mode: 'every_time',
    approver_roles: ['ANALYST', 'FINANCE_ETL'],
  })
  await expect.element(picker).not.toBeInTheDocument()
})

it('drops the role menu without a change on Escape', async () => {
  const { screen, set } = await mount()
  await screen.getByRole('button', { name: 'Role' }).click()
  const picker = screen.getByRole('combobox', { name: 'Add a role that may approve' })
  await expect.element(picker).toHaveFocus()
  // The first Escape closes the open list, the next one leaves the picker.
  await picker.click()
  await expect.element(screen.getByRole('option', { name: 'OPS_ADMIN' })).toBeVisible()
  await userEvent.keyboard('{Escape}')
  await expect.element(screen.getByRole('option', { name: 'OPS_ADMIN' })).not.toBeInTheDocument()
  await expect.element(picker).toBeInTheDocument()
  await userEvent.keyboard('{Escape}')
  await expect.element(picker).not.toBeInTheDocument()
  expect(set).not.toHaveBeenCalled()
})
