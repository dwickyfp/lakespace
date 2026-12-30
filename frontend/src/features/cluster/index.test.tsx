import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { page } from 'vitest/browser'
import { render } from 'vitest-browser-react'
import { ClusterMonitorPage, RuntimeHealthPanel } from './index'
import { fetchFeMetrics, fetchRuntimeHealth, type RuntimeHealthResponse } from './api'
import '@/styles/index.css'

vi.mock('./api', async (original) => ({
  ...(await original<typeof import('./api')>()),
  fetchRuntimeHealth: vi.fn(),
  fetchFeMetrics: vi.fn(),
}))

const healthy: RuntimeHealthResponse = {
  checked_at: '2026-09-21T00:00:00Z',
  gateway: {
    status: 'healthy',
    message: 'The query engine is ready to serve queries.',
  },
  redis: { status: 'healthy', message: 'Redis responded to PING.' },
  scheduler: {
    status: 'healthy',
    message: 'An active scheduler holds the leader lease.',
  },
  worker: {
    status: 'healthy',
    message: '2 active workers reporting heartbeats.',
    instances: 2,
  },
}

afterEach(async () => {
  await page.viewport(1280, 800)
})

describe('RuntimeHealthPanel', () => {
  it('shows each live service and the healthy summary', async () => {
    const { getByText } = await render(
      <RuntimeHealthPanel
        data={healthy}
        isLoading={false}
        isError={false}
        onRetry={() => {}}
      />,
    )

    await expect.element(getByText('Query engine', { exact: true })).toBeInTheDocument()
    await expect.element(getByText('Session store', { exact: true })).toBeInTheDocument()
    await expect.element(getByText('Scheduler', { exact: true })).toBeInTheDocument()
    await expect.element(getByText('Workers', { exact: true })).toBeInTheDocument()
    await expect.element(getByText('All healthy')).toBeInTheDocument()
    // Healthy services read in plain words, not the service's internal message.
    await expect.element(getByText('2 ready')).toBeInTheDocument()
    await expect.element(getByText('Redis responded to PING.')).not.toBeInTheDocument()
  })

  it('makes unhealthy state prominent without inventing a count', async () => {
    const data: RuntimeHealthResponse = {
      ...healthy,
      scheduler: {
        status: 'unhealthy',
        message: 'No scheduler currently holds the leader lease.',
      },
    }
    const { getByText } = await render(
      <RuntimeHealthPanel
        data={data}
        isLoading={false}
        isError={false}
        onRetry={() => {}}
      />,
    )

    await expect
      .element(getByText('1 service needs attention'))
      .toBeInTheDocument()
    await expect.element(getByText('Unhealthy')).toBeInTheDocument()
  })

  it('counts a query engine that is not ready as a service that needs attention', async () => {
    const data: RuntimeHealthResponse = {
      ...healthy,
      gateway: {
        status: 'unhealthy',
        message: 'The query engine is not ready to serve queries.',
      },
    }
    const { getByText } = await render(
      <RuntimeHealthPanel
        data={data}
        isLoading={false}
        isError={false}
        onRetry={() => {}}
      />,
    )

    await expect.element(getByText('1 service needs attention')).toBeInTheDocument()
    await expect
      .element(getByText('The query engine is not ready to serve queries.'))
      .toBeInTheDocument()
  })

  it('shows a working retry action when the endpoint fails', async () => {
    const onRetry = vi.fn()
    const { getByRole, getByText } = await render(
      <RuntimeHealthPanel
        data={undefined}
        isLoading={false}
        isError
        onRetry={onRetry}
      />,
    )

    await expect
      .element(getByText('Could not check LakeSpace services'))
      .toBeInTheDocument()
    await getByRole('button', { name: 'Retry' }).click()
    expect(onRetry).toHaveBeenCalledOnce()
  })

  it('stays inside a narrow viewport', async () => {
    await page.viewport(375, 800)
    const { container } = await render(
      <RuntimeHealthPanel
        data={healthy}
        isLoading={false}
        isError={false}
        onRetry={() => {}}
      />,
    )

    expect(container.scrollWidth).toBeLessThanOrEqual(container.clientWidth)
  })
})

describe('Cluster Monitor query metrics', () => {
  async function showCluster() {
    vi.mocked(fetchRuntimeHealth).mockResolvedValue(healthy)
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    return render(
      <QueryClientProvider client={client}>
        <ClusterMonitorPage />
      </QueryClientProvider>,
    )
  }

  it('shows workload across pools and updates a partial snapshot on refresh', async () => {
    await page.viewport(375, 800)
    vi.mocked(fetchFeMetrics)
      .mockResolvedValueOnce({ metrics: { queries_queued: 0 } })
      .mockResolvedValueOnce({
        metrics: {
          queries_running: 17,
          queries_queued: 9,
          connection_total: 45,
          query_cancelled: 6,
          result_cache_hits: 324,
        },
      })
    const { getByText, getByRole, container } = await showCluster()
    await expect.element(getByText('At last refresh')).toBeVisible()
    const reading = (label: string) => getByText(label, { exact: true }).element().nextElementSibling
    expect(reading('Queued')).toHaveTextContent('0')
    expect(reading('Running')).toHaveTextContent('—')
    expect(reading('Result cache hits')).toHaveTextContent('—')
    await getByRole('button', { name: 'Refresh' }).click()
    await expect.element(getByText('324')).toBeVisible()
    expect(reading('Running')).toHaveTextContent('17')
    expect(reading('Queued')).toHaveTextContent('9')
    expect(reading('Connections')).toHaveTextContent('45')
    expect(reading('Cancelled')).toHaveTextContent('6')
    expect(reading('Result cache hits')).toHaveTextContent('324')
    expect(container.scrollWidth).toBeLessThanOrEqual(container.clientWidth)
  })

  it('clears previous readings when the engine returns no counters', async () => {
    vi.mocked(fetchFeMetrics)
      .mockResolvedValueOnce({ metrics: { queries_running: 3 } })
      .mockResolvedValueOnce({ metrics: {} })
    const { getByText, getByRole } = await showCluster()
    await expect.element(getByText('Running', { exact: true })).toBeVisible()
    await getByRole('button', { name: 'Refresh' }).click()
    await expect.element(getByText('No query counters reported')).toBeVisible()
    await expect.element(getByText('Running', { exact: true })).not.toBeInTheDocument()
  })
})
