import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { describe, expect, it, vi } from 'vitest'
import { render } from 'vitest-browser-react'
import { page, userEvent } from 'vitest/browser'
import { TableDetail } from './table-detail'
import type { ExplorerNode, StreamPipelineSummary, TableDetailResponse } from './types'
import '@/styles/index.css'

vi.mock('sonner', () => ({ toast: { success: vi.fn(), error: vi.fn() } }))
vi.mock('@tanstack/react-router', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@tanstack/react-router')>()),
  Link: ({ children, to }: { children: React.ReactNode; to: string }) => <a href={to}>{children}</a>,
}))
vi.mock('@/features/assistant/assistant-provider', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/features/assistant/assistant-provider')>()),
  useAssistant: () => ({ askAstro: vi.fn() }),
}))
vi.mock('@/lib/api-client', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/api-client')>()),
  api: { get: vi.fn(async () => ({})), post: vi.fn(async () => ({})) },
}))

const node: ExplorerNode = {
  id: 'lake-sales-stream_pipeline-city_revenue',
  label: 'city_revenue',
  type: 'stream_pipeline',
  path: ['lake', 'sales', 'Stream pipelines', 'city_revenue'],
  metadata: [],
  catalog: 'lake',
  database: 'sales',
  native: true,
}

const detail: TableDetailResponse = {
  name: 'city_revenue',
  database: 'sales',
  catalog: 'lake',
  columns: [],
  properties: { primary_key: null, partition_key: null, properties: {}, create_ddl: null },
  row_count: null,
  data_size: null,
}

const pipeline: StreamPipelineSummary = {
  name: 'city_revenue',
  state: 'active',
  suspended: false,
  refresh_mode: 'aggregate',
  requested_mode: 'auto',
  primary_key: null,
  schema_evolution: 'OFF',
  auto_compact: 'ON',
  compact_every: 32,
  check_interval_seconds: 1,
  lag_seconds: 2,
  last_state: 'succeeded',
  last_refresh_mode: 'aggregate',
  refresh_reason: 'change',
}

function show(summary: StreamPipelineSummary, onQuery: (sql: string) => void) {
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <TableDetail
        node={node}
        tableDetail={detail}
        isSourceRelation={false}
        pipeline={summary}
        tab='pipeline'
        onTabChange={() => {}}
        onQuery={onQuery}
      />
    </QueryClientProvider>,
  )
}

describe('a stream pipeline in the explorer', () => {
  it('is named a stream pipeline and opens on how it runs', async () => {
    const onQuery = vi.fn()
    await show(pipeline, onQuery)
    await expect.element(page.getByText('Stream pipeline', { exact: true })).toBeVisible()
    await expect.element(page.getByRole('tab', { name: 'Pipeline', selected: true })).toBeVisible()
    await expect.element(page.getByText('Aggregate').first()).toBeVisible()
    await expect.element(page.getByText('32 runs')).toBeVisible()

    await userEvent.click(page.getByRole('button', { name: 'Suspend' }))
    expect(onQuery).toHaveBeenLastCalledWith('ALTER STREAM PIPELINE lake.sales.city_revenue SUSPEND;')
    await userEvent.click(page.getByRole('button', { name: 'Refresh now' }))
    expect(onQuery).toHaveBeenLastCalledWith('ALTER STREAM PIPELINE lake.sales.city_revenue REFRESH;')
  })

  it('offers Resume for a suspended pipeline', async () => {
    const onQuery = vi.fn()
    await show({ ...pipeline, suspended: true }, onQuery)
    await expect.element(page.getByText('Suspended').first()).toBeVisible()
    await userEvent.click(page.getByRole('button', { name: 'Resume' }))
    expect(onQuery).toHaveBeenLastCalledWith('ALTER STREAM PIPELINE lake.sales.city_revenue RESUME;')
  })
})
