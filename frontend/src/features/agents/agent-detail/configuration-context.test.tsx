import { useState, type ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render } from 'vitest-browser-react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import '@/styles/index.css'
import { semanticViewsApi } from '@/features/intelligence/semantic-views-api'
import { ontologyApi, type Ontology, type ReleaseSummary } from '@/features/ontology/api'
import { agentsApi, agentVersionsApi, type Agent, type AgentContextPreview, type AgentCreateInput } from '../api'
import { AgentConfigurationTab, useAgentDraft, type ConfigSection } from './configuration-tab'

vi.mock('@tanstack/react-router', () => ({
  Link: ({ children, to }: { children: ReactNode; to: string }) => <a href={to}>{children}</a>,
}))

/** The page holds the draft and the Save button; this stands in for it. */
function Config({ agent }: { agent: Agent }) {
  const editor = useAgentDraft(agent, { onSaved: () => {} })
  const [section, setSection] = useState<ConfigSection>('data')
  return (
    <>
      <button type='button' disabled={!editor.isDirty} onClick={editor.save}>Save changes</button>
      <AgentConfigurationTab agent={agent} editor={editor} section={section} onSection={setSection} />
    </>
  )
}

const AGENT: Agent = {
  agent_id: 'agent-1', owner_name: 'sam', database_name: null, schema_name: null, name: 'Revenue analyst',
  description: '', avatar: null, color: null, model_provider_id: null, model_name: null,
  instructions_response: '', instructions_orchestration: '', response_style: null, sample_questions: [],
  budget_seconds: null, budget_tokens: null, tool_not_accessible: 'accept', default_tools: ['semantic_query'],
  default_skills: [], discoverable_skills: [], policy: 'auto_read_only', semantic_model_id: null,
  semantic_model_ids: [], semantic_view_ids: ['v_orders'], visibility: 'private', agent_context: null,
  created_at: '2026-12-01T00:00:00Z', updated_at: '2026-12-01T00:00:00Z',
}

const SALES: Ontology = {
  id: 'ont_sales', revision: 1, slug: 'sales', label: 'Sales', description: '', status: 'ACTIVE', legacy: false,
  steward_roles: ['SALES_STEWARD'], reader_roles: [], can_release: false, updated_at: '2026-12-01T00:00:00Z',
}

function release(id: string, sequence: number): ReleaseSummary {
  return {
    id, revision: 1, sequence, base_release_id: null, manifest_hash: 'h', status: 'PUBLISHED', note: '',
    published_at: '2026-12-01T00:00:00Z', created_at: '2026-12-01T00:00:00Z',
    actor: { principal: 'sam', active_role: 'SALES_STEWARD' }, member_counts: {},
  }
}

function mount(agent: Agent) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><Config agent={agent} /></QueryClientProvider>)
}

let saved: AgentCreateInput[] = []

beforeEach(() => {
  saved = []
  // Sections this test does not look at read empty lists.
  vi.spyOn(globalThis, 'fetch').mockImplementation(async () =>
    new Response('[]', { status: 200, headers: { 'Content-Type': 'application/json' } }))
  vi.spyOn(agentsApi, 'dataAccess').mockResolvedValue({ role: 'SALES_STEWARD', views: [], tables: [] })
  vi.spyOn(semanticViewsApi, 'list').mockResolvedValue([
    { id: 'v_orders', name: 'orders', status: 'ACTIVE', active_version: 3 } as never,
    { id: 'v_returns', name: 'returns', status: 'ACTIVE', active_version: 1 } as never,
  ])
  vi.spyOn(semanticViewsApi, 'get').mockImplementation(async (id) => ({
    id, active_version: id === 'v_orders' ? 3 : 1,
    versions: id === 'v_orders'
      ? [{ version: 3, status: 'ACTIVE' }, { version: 2, status: 'DEPRECATED' }, { version: 4, status: 'DRAFT' }]
      : [{ version: 1, status: 'ACTIVE' }],
  }) as never)
  vi.spyOn(ontologyApi, 'ontologies').mockResolvedValue([SALES])
  vi.spyOn(ontologyApi, 'releases').mockResolvedValue([release('rel_s1', 1), release('rel_s2', 2)])
  vi.spyOn(ontologyApi, 'currentRelease').mockResolvedValue({ release: release('rel_s2', 2), previous_release_id: 'rel_s1' })
  vi.spyOn(agentVersionsApi, 'save').mockImplementation(async (_agent, configuration) => {
    saved.push(configuration)
    return { version_id: 'v1', label: 'Draft', created_at: '', configuration }
  })
})

afterEach(async () => {
  await cleanup()
  vi.restoreAllMocks()
})

describe('Business context', () => {
  it('pins an ontology release and view versions in Explicit mode and saves them', async () => {
    const screen = await mount(AGENT)
    await expect.element(screen.getByText('answers from the current published ontology', { exact: false })).toBeVisible()
    await screen.getByRole('radio', { name: 'Explicit' }).click()

    // The views the agent used start pinned at their active version; the plain picker is gone.
    await expect.element(screen.getByRole('list', { name: 'Pinned views' })).toMatchTextContent('orders')
    expect(screen.getByRole('heading', { name: 'Semantic views', exact: true }).query()).toBeNull()

    await screen.getByRole('button', { name: 'Add ontology' }).click()
    await screen.getByRole('option', { name: 'Sales' }).click()
    // The current release is the default.
    await expect.element(screen.getByRole('combobox', { name: 'Release of Sales' })).toMatchTextContent('rel_s2')
    await screen.getByRole('combobox', { name: 'Release of Sales' }).click()
    await screen.getByRole('option', { name: /rel_s1/ }).click()

    await screen.getByRole('button', { name: 'Add view' }).click()
    await screen.getByRole('option', { name: 'returns' }).click()
    await screen.getByRole('combobox', { name: 'Version of orders' }).click()
    // Draft versions are not offered.
    expect(screen.getByRole('option', { name: 'Version 4' }).query()).toBeNull()
    await screen.getByRole('option', { name: 'Version 2' }).click()

    await screen.getByRole('button', { name: 'Save changes' }).click()
    await vi.waitFor(() => expect(saved).toHaveLength(1))
    expect(saved[0].agent_context).toEqual({
      context_mode: 'EXPLICIT',
      ontology_pins: [{ ontology_id: 'ont_sales', release_id: 'rel_s1' }],
      semantic_views: [{ view_id: 'v_orders', version: 2 }, { view_id: 'v_returns', version: 1 }],
    })
    expect(saved[0].semantic_view_ids).toEqual(['v_orders', 'v_returns'])
  })

  it('asks before going back to Legacy, then saves no context', async () => {
    const screen = await mount({
      ...AGENT,
      agent_context: {
        context_mode: 'EXPLICIT',
        ontology_pins: [{ ontology_id: 'ont_sales', release_id: 'rel_s2' }],
        semantic_views: [{ view_id: 'v_orders', version: 3 }],
      },
    })
    await expect.element(screen.getByRole('list', { name: 'Pinned ontologies' })).toMatchTextContent('Sales')
    await screen.getByRole('radio', { name: 'Legacy' }).click()
    await expect.element(screen.getByRole('alertdialog')).toMatchTextContent('pinned ontology releases and view versions are cleared')
    await screen.getByRole('button', { name: 'Cancel' }).click()
    await expect.element(screen.getByRole('list', { name: 'Pinned ontologies' })).toBeVisible()

    await screen.getByRole('radio', { name: 'Legacy' }).click()
    await screen.getByRole('button', { name: 'Clear pins' }).click()
    await expect.element(screen.getByRole('heading', { name: 'Semantic views', exact: true })).toBeVisible()
    await screen.getByRole('button', { name: 'Save changes' }).click()
    await vi.waitFor(() => expect(saved).toHaveLength(1))
    expect(saved[0].agent_context).toBeNull()
    expect(saved[0].semantic_view_ids).toEqual(['v_orders'])
  })

  it.each<[AgentContextPreview['resolution'], string]>([
    [{
      code: 'RESOLVED_DEFINITION', ambiguities: [],
      concepts: [{ id: 'c1', ontology_id: 'ont_sales', release_id: 'rel_s2', qualified_name: 'Sales.NetRevenue', label: 'Net revenue', definition: '', semantic_views: ['v_orders'] }],
    }, 'Answers with Net revenue (Sales)'],
    [{
      code: 'CLARIFICATION_REQUIRED', concepts: [],
      ambiguities: [{ term: 'revenue', candidates: [
        { id: 'c1', ontology_id: 'ont_sales', qualified_name: 'Sales.NetRevenue', label: 'Net revenue' },
        { id: 'c2', ontology_id: 'ont_sales', qualified_name: 'Sales.GrossRevenue', label: 'Gross revenue' },
      ] }],
    }, 'Will ask which one is meant: Net revenue (Sales), Gross revenue (Sales)'],
    [{ code: 'NO_GROUNDED_CONCEPT', concepts: [], ambiguities: [] }, 'Names no business term this agent knows; it will not query'],
    [{ code: 'CONTEXT_UNAVAILABLE', concepts: [], ambiguities: [] }, "Your role cannot read this agent's ontologies"],
  ])('previews a question in plain words (%#)', async (resolution, text) => {
    const preview = vi.spyOn(agentsApi, 'previewContext').mockResolvedValue({
      scope: {
        context_mode: 'EXPLICIT', scope_hash: 'h',
        ontologies: [{ ontology_id: 'ont_sales', release_id: 'rel_s2', manifest_hash: 'm', label: 'Sales' }],
        semantic_views: [{ view_id: 'v_orders', version: 3, fingerprint: 'f' }],
        withheld_ontologies: 2,
      },
      resolution,
    })
    const context = {
      context_mode: 'EXPLICIT' as const,
      ontology_pins: [{ ontology_id: 'ont_sales', release_id: 'rel_s2' }],
      semantic_views: [{ view_id: 'v_orders', version: 3 }],
    }
    const screen = await mount({ ...AGENT, agent_context: context })
    await screen.getByLabelText('Try a question').fill('What was revenue last month?')
    await screen.getByRole('button', { name: 'Preview', exact: true }).click()

    await expect.element(screen.getByText(text)).toBeVisible()
    await expect.element(screen.getByText('Ontologies: Sales (rel_s2)')).toBeVisible()
    await expect.element(screen.getByText('Semantic Views: orders version 3')).toBeVisible()
    await expect.element(screen.getByText('2 ontologies hidden from your role')).toBeVisible()
    expect(preview).toHaveBeenCalledWith({
      agent_id: 'agent-1', agent_context: context, text: 'What was revenue last month?',
    })
  })

  it('shows the server\'s reason when a pin is refused', async () => {
    const { ApiError } = await import('@/lib/api-client')
    vi.spyOn(agentsApi, 'previewContext').mockRejectedValue(new ApiError(422, 'Release rel_x is not published'))
    const screen = await mount({
      ...AGENT,
      agent_context: { context_mode: 'EXPLICIT', ontology_pins: [{ ontology_id: 'ont_sales', release_id: 'rel_x' }], semantic_views: [] },
    })
    await screen.getByRole('button', { name: 'Preview', exact: true }).click()
    await expect.element(screen.getByRole('alert')).toMatchTextContent('Release rel_x is not published')
  })
})
