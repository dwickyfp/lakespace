import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, render } from 'vitest-browser-react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { toast } from 'sonner'
import { ApiError } from '@/lib/api-client'
import { useAuthStore } from '@/stores/auth-store'
import { semanticViewsApi } from '@/features/intelligence/semantic-views-api'
import { ontologyApi, type Domain, type Ontology, type ReleaseSummary } from './api'
import { ConceptsTab } from './concepts-tab'
import { BusinessOntology } from './index'
import { SelectedOntologyProvider } from './model'
import { ReleasesTab } from './releases-tab'
import '@/styles/index.css'

vi.mock('@tanstack/react-router', () => ({
  getRouteApi: () => ({ useSearch: () => ({}), useNavigate: () => () => {} }),
  Link: ({ children }: { children: React.ReactNode }) => <a>{children}</a>,
}))
vi.mock('@/components/layout/header', () => ({ Header: () => null }))
vi.mock('@/components/layout/main', () => ({
  Main: ({ children }: { children: React.ReactNode }) => <main>{children}</main>,
}))

function ontology(overrides: Partial<Ontology>): Ontology {
  return {
    id: 'ont_legacy', revision: 1, slug: 'legacy', label: 'Legacy ontology', description: '',
    status: 'ACTIVE', legacy: true, steward_roles: ['ACCOUNTADMIN'], reader_roles: [],
    can_release: false, updated_at: '2026-12-01T00:00:00Z', ...overrides,
  }
}

const legacy = ontology({})
const sales = ontology({ id: 'ont_sales', slug: 'sales', label: 'Sales', legacy: false, steward_roles: ['SALES_STEWARD'] })

function domain(id: string, path: string, ontologyId: string): Domain {
  return {
    id, revision: 1, name: path, qualified_path: path, parent_id: null, description: '',
    steward_roles: ['SALES_STEWARD'], visibility_roles: [], status: 'ACTIVE', can_review: true,
    updated_at: '2026-12-01T00:00:00Z', ontology_id: ontologyId,
  }
}

function release(overrides: Partial<ReleaseSummary> = {}): ReleaseSummary {
  return {
    id: 'rel_sales_1', revision: 1, sequence: 1, base_release_id: null, manifest_hash: 'a'.repeat(64),
    status: 'PUBLISHED', note: 'First', published_at: '2026-12-01T00:00:00Z', created_at: '2026-12-01T00:00:00Z',
    actor: { principal: 'sam', active_role: 'SALES_STEWARD' }, member_counts: { concept: 2 }, ...overrides,
  }
}

function signIn(activeRole: string) {
  useAuthStore.setState((state) => ({
    ...state,
    auth: { ...state.auth, user: { username: 'sam', roles: [activeRole], activeRole } },
  }))
}

function mount(node: React.ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}>{node}</QueryClientProvider>)
}

beforeEach(() => {
  signIn('SALES_STEWARD')
  vi.spyOn(ontologyApi, 'graph').mockResolvedValue({ release: null, draft: null, domains: [], concepts: [], relations: [] })
  vi.spyOn(ontologyApi, 'proposals').mockResolvedValue([])
  vi.spyOn(ontologyApi, 'domains').mockImplementation(async (id = 'ont_legacy') =>
    id === 'ont_sales' ? [domain('dom_s', 'Pipeline', 'ont_sales')] : [domain('dom_l', 'Finance', 'ont_legacy')])
  vi.spyOn(semanticViewsApi, 'list').mockResolvedValue([])
})

afterEach(async () => {
  await cleanup()
  vi.restoreAllMocks()
})

it('switches the ontology in the header and reads that ontology\'s domains and releases', async () => {
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([legacy, sales])
  const releases = vi.spyOn(ontologyApi, 'releases').mockResolvedValue([release()])
  const current = vi.spyOn(ontologyApi, 'currentRelease').mockResolvedValue({ release: release(), previous_release_id: null })
  const changed = vi.fn()
  const screen = await mount(<BusinessOntology tab='domains' onOntologyChange={changed} />)

  await expect.element(screen.getByText('Finance', { exact: true })).toBeVisible()
  await screen.getByRole('combobox', { name: 'Ontology' }).click()
  await screen.getByRole('option', { name: 'Sales' }).click()
  await expect.element(screen.getByText('Pipeline', { exact: true })).toBeVisible()
  expect(changed).toHaveBeenCalledWith('ont_sales')
  expect(ontologyApi.domains).toHaveBeenCalledWith('ont_sales')
  // The canvas and legacy-only tabs describe the legacy ontology, so they are gone.
  expect(screen.getByRole('tab', { name: 'Overview' }).query()).toBeNull()
  expect(screen.getByRole('button', { name: 'New concept' }).query()).toBeNull()

  await screen.getByRole('tab', { name: 'Releases' }).click()
  await expect.element(screen.getByText('rel_sales_1', { exact: false }).first()).toBeVisible()
  expect(releases).toHaveBeenCalledWith('ont_sales')
  expect(current).toHaveBeenCalledWith('ont_sales')
  // A steward without release rights reads releases only.
  expect(screen.getByRole('button', { name: 'Prepare a release' }).query()).toBeNull()
})

it('marks an archived ontology and offers no release actions on it', async () => {
  signIn('ACCOUNTADMIN')
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([legacy, { ...sales, status: 'ARCHIVED', can_release: true }])
  vi.spyOn(ontologyApi, 'releases').mockResolvedValue([release(), release({ id: 'rel_sales_0', sequence: 0 })])
  vi.spyOn(ontologyApi, 'currentRelease').mockResolvedValue({ release: release(), previous_release_id: null })
  const screen = await mount(<BusinessOntology tab='releases' ontologyId='ont_sales' />)

  await expect.element(screen.getByText('Archived', { exact: true })).toBeVisible()
  await expect.element(screen.getByText('This ontology is archived', { exact: false })).toBeVisible()
  expect(screen.getByRole('button', { name: 'Prepare a release' }).query()).toBeNull()
  expect(screen.getByRole('button', { name: 'Roll back' }).query()).toBeNull()
})

it('publishes with an operation id and the release the page showed, and explains a lost race', async () => {
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([legacy, { ...sales, can_release: true }])
  vi.spyOn(ontologyApi, 'currentRelease').mockResolvedValue({ release: release(), previous_release_id: null })
  vi.spyOn(ontologyApi, 'releases').mockResolvedValue([
    release({ id: 'rel_sales_2', sequence: 2, status: 'PREPARED', base_release_id: 'rel_sales_1', published_at: null }),
    release(),
  ])
  const publish = vi.spyOn(ontologyApi, 'publishRelease').mockRejectedValue(
    new ApiError(409, 'Another release was published; prepare again')
  )
  const error = vi.spyOn(toast, 'error').mockImplementation(() => 'error')
  const screen = await mount(
    <SelectedOntologyProvider value='ont_sales'>
      <ReleasesTab />
    </SelectedOntologyProvider>
  )

  await screen.getByRole('button', { name: 'Publish' }).click()
  await vi.waitFor(() => expect(publish).toHaveBeenCalledTimes(1))
  expect(publish).toHaveBeenCalledWith('ont_sales', 'rel_sales_2', {
    operation_id: expect.stringMatching(/^[0-9a-f-]{36}$/),
    expected_base_release_id: 'rel_sales_1',
  })
  await vi.waitFor(() =>
    expect(error).toHaveBeenCalledWith('Another release was published. Reload and prepare again.'))

  // A second click is a new operation.
  await screen.getByRole('button', { name: 'Publish' }).click()
  await vi.waitFor(() => expect(publish).toHaveBeenCalledTimes(2))
  expect(publish.mock.calls[1][2].operation_id).not.toBe(publish.mock.calls[0][2].operation_id)
})

it('previews bootstrapping several views as a diff and proposes only the new concepts', async () => {
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([legacy, sales])
  vi.spyOn(ontologyApi, 'concepts').mockResolvedValue({
    scope: 'current', release_id: null, manifest_hash: null, concepts: [], truncated: false,
  })
  vi.spyOn(semanticViewsApi, 'list').mockResolvedValue([
    { id: 'v_orders', name: 'orders', active_version: 3 } as never,
    { id: 'v_returns', name: 'returns', active_version: 1 } as never,
  ])
  const row = { version: 3, description: '', synonyms: [], unit: null }
  const preview = vi.spyOn(ontologyApi, 'bootstrapPreview').mockResolvedValue({
    domain_id: 'dom_s', ontology_id: 'ont_sales',
    counts: { create: 1, exists: 1, collision: 1 },
    rows: [
      { ...row, view_id: 'v_orders', view_name: 'orders', metric: 'net_revenue', slug: 'NetRevenue', label: 'Net revenue', unit: 'IDR', action: 'create' },
      { ...row, view_id: 'v_orders', view_name: 'orders', metric: 'order_count', slug: 'Orders', label: 'Orders', action: 'exists', concept_id: 'con_o' },
      { ...row, view_id: 'v_returns', view_name: 'returns', metric: 'refunds', slug: 'Refunds', label: 'Refunds', action: 'collision', reason: 'Refunds already names another concept' },
    ],
  })
  const bootstrap = vi.spyOn(ontologyApi, 'bootstrap').mockResolvedValue({
    id: 'prp_b', changes: [{ target: 'concept', op: 'create' }],
  } as never)
  const screen = await mount(
    <SelectedOntologyProvider value='ont_sales'>
      <ConceptsTab />
    </SelectedOntologyProvider>
  )

  await screen.getByRole('button', { name: 'Draft from Semantic Views' }).click()
  await screen.getByRole('checkbox', { name: 'orders' }).click()
  await screen.getByRole('checkbox', { name: 'returns' }).click()
  await screen.getByRole('combobox', { name: 'Domain' }).last().click()
  await screen.getByRole('option', { name: 'Pipeline' }).click()
  await screen.getByRole('button', { name: 'Preview' }).click()

  expect(preview).toHaveBeenCalledWith({ view_ids: ['v_orders', 'v_returns'], domain_id: 'dom_s' })
  const table = (name: string) => screen.getByRole('table', { name })
  await expect.element(table('Create')).toMatchTextContent('orders.net_revenue')
  await expect.element(table('Already bound')).toMatchTextContent('orders.order_count')
  await expect.element(table('Collision')).toMatchTextContent('Refunds already names another concept')

  await screen.getByRole('button', { name: 'Propose 1 concept' }).click()
  await vi.waitFor(() => expect(bootstrap).toHaveBeenCalledTimes(1))
  expect(bootstrap.mock.calls[0][0]).toEqual({
    view_ids: ['v_orders', 'v_returns'], domain_id: 'dom_s', operation_id: expect.stringMatching(/^[0-9a-f-]{36}$/),
  })
})

it('does not propose when the preview has nothing new', async () => {
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([legacy])
  vi.spyOn(ontologyApi, 'concepts').mockResolvedValue({
    scope: 'current', release_id: null, manifest_hash: null, concepts: [], truncated: false,
  })
  vi.spyOn(semanticViewsApi, 'list').mockResolvedValue([{ id: 'v_orders', name: 'orders', active_version: 3 } as never])
  vi.spyOn(ontologyApi, 'bootstrapPreview').mockResolvedValue({
    domain_id: 'dom_l', ontology_id: 'ont_legacy', counts: { create: 0, exists: 1, collision: 0 },
    rows: [{ view_id: 'v_orders', view_name: 'orders', version: 3, metric: 'order_count', slug: 'Orders', label: 'Orders', unit: null, description: '', synonyms: [], action: 'exists' }],
  })
  const screen = await mount(<ConceptsTab />)

  await screen.getByRole('button', { name: 'Draft from Semantic Views' }).click()
  await screen.getByRole('checkbox', { name: 'orders' }).click()
  await screen.getByRole('combobox', { name: 'Domain' }).last().click()
  await screen.getByRole('option', { name: 'Finance' }).click()
  await screen.getByRole('button', { name: 'Preview' }).click()
  await expect.element(screen.getByRole('button', { name: 'Propose 0 concepts' })).toBeDisabled()
})
