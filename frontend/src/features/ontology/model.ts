import { createContext, useContext, useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import type { StatusTone } from '@/components/ui/status-badge'
import { ApiError } from '@/lib/api-client'
import { useAuthStore } from '@/stores/auth-store'
import { semanticViewsApi } from '@/features/intelligence/semantic-views-api'
import {
  LEGACY_ONTOLOGY,
  ontologyApi,
  type Change,
  type Concept,
  type ConceptKind,
  type Domain,
  type Ontology,
  type ProposalStatus,
  type RelationType,
  type ReleaseSummary,
} from './api'

export const KIND_LABELS: Record<ConceptKind, string> = {
  METRIC: 'Metric',
  MEASURE: 'Measure',
  DIMENSION: 'Dimension',
  BUSINESS_ENTITY: 'Business entity',
  TERM: 'Term',
  POLICY: 'Policy',
  GOAL: 'Goal',
  BUSINESS_EVENT_TYPE: 'Event type',
  ACTION_TYPE: 'Action type',
  PROCESS: 'Process',
}

export const RELATION_LABELS: Record<RelationType, string> = {
  IS_A: 'is a kind of',
  HAS_PART: 'has part',
  DERIVES: 'derives',
  MEASURES: 'measures',
  APPLIES_TO: 'applies to',
  EQUIVALENT_TO: 'is equivalent to',
  RELATED_TO: 'is related to',
  AFFECTS_GOAL: 'affects goal',
}

export const PROPOSAL_TONE: Record<ProposalStatus, StatusTone> = {
  PENDING: 'warning',
  APPROVED: 'info',
  APPLIED: 'success',
  REJECTED: 'danger',
  WITHDRAWN: 'neutral',
}

export const RELEASE_TONE: Record<ReleaseSummary['status'], StatusTone> = {
  PREPARED: 'info',
  BLOCKED: 'danger',
  PUBLISHED: 'success',
}

export function useIsAdmin(): boolean {
  return useAuthStore(
    (state) => (state.auth.user?.activeRole ?? '').toUpperCase() === 'ACCOUNTADMIN'
  )
}

/** Query keys carry the security epoch, so a role switch never shows cached meaning. */
export function useOntologyKey(...parts: unknown[]): unknown[] {
  const epoch = useAuthStore((state) => state.securityEpoch)
  return ['ontology', epoch, ...parts]
}

/**
 * The ontology the Business Ontology page shows. Tabs and dialogs read it, so
 * domains, concepts and releases always belong to the one in the header.
 */
const SelectedOntology = createContext<string>(LEGACY_ONTOLOGY)
export const SelectedOntologyProvider = SelectedOntology.Provider

export function useOntologyId(): string {
  return useContext(SelectedOntology)
}

/** The ontologies the active role may read; ``ont_legacy`` first. */
export function useOntologies() {
  return useQuery({ queryKey: useOntologyKey('ontologies'), queryFn: ontologyApi.ontologies })
}

/** The selected ontology's registry entry, once the list has loaded. */
export function useSelectedOntology(): Ontology | undefined {
  const ontologyId = useOntologyId()
  return useOntologies().data?.find((item) => item.id === ontologyId)
}

/** Prepare, publish and roll back: only for a role that releases an active ontology. */
export function useCanRelease(): boolean {
  const ontology = useSelectedOntology()
  return Boolean(ontology?.can_release && ontology.status === 'ACTIVE')
}

export function useDomains() {
  const ontologyId = useOntologyId()
  return useQuery({
    queryKey: useOntologyKey('domains', ontologyId),
    queryFn: () => ontologyApi.domains(ontologyId),
  })
}

export function useWorkingConcepts() {
  const ontologyId = useOntologyId()
  return useQuery({
    queryKey: useOntologyKey('concepts', ontologyId, 'working', '', ''),
    queryFn: () => ontologyApi.concepts({ scope: 'working', ontologyId }),
  })
}

export function splitList(value: string): string[] {
  return value
    .split(/[\n,]/)
    .map((item) => item.trim())
    .filter(Boolean)
}

export function formatDate(value: string | null | undefined): string {
  if (!value) return ''
  const date = new Date(value)
  return Number.isNaN(date.getTime())
    ? value
    : date.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' })
}

/**
 * Names for every concept a proposal mentions: existing ones from the working
 * state, and the ones the proposal itself creates.
 */
export function conceptNames(
  changes: Change[],
  concepts: Concept[],
  domains: Map<string, Domain>,
  views: { id: string; name: string }[] = []
): Map<string, string> {
  const names = new Map(concepts.map((item) => [item.id, item.qualified_name]))
  for (const view of views) names.set(`view:${view.id}`, view.name)
  for (const change of changes) {
    if (change.target === 'concept' && change.op === 'create' && change.body && change.concept_id) {
      const domain = domains.get(change.body.domain_id)?.qualified_path ?? 'New'
      names.set(change.concept_id, `${domain}.${change.body.slug}`)
    }
  }
  return names
}

/** One readable line per proposed change. */
export function describeChange(change: Change, names: Map<string, string>): string {
  const name = (conceptId: string | undefined) =>
    (conceptId && names.get(conceptId)) || 'a concept you cannot see'
  if (change.target === 'concept') {
    if (change.op === 'create' && change.body) {
      return `Add ${KIND_LABELS[change.body.kind].toLowerCase()} ${name(change.concept_id)}`
    }
    if (change.op === 'update') return `Revise ${name(change.concept_id)}`
    return `Deprecate ${name(change.concept_id)}`
  }
  if (change.target === 'relation') {
    const line = `${name(change.source_id)} ${RELATION_LABELS[change.type]} ${name(change.target_id)}`
    return change.op === 'create' ? `Link ${line}` : `Remove the link ${line}`
  }
  if (change.op === 'create') {
    const view = names.get(`view:${change.view_id}`) ?? change.view_id
    return `Compute ${name(change.concept_id)} with ${view} metric ${change.metric}`
  }
  return `Revoke binding ${change.representation_id}`
}

/** Proposals that change a concept, for the concept detail. */
export function useConceptProposals(conceptId: string) {
  const proposals = useQuery({
    queryKey: useOntologyKey('proposals', 'PENDING'),
    queryFn: () => ontologyApi.proposals('PENDING'),
  })
  return useMemo(
    () =>
      (proposals.data ?? []).filter((proposal) =>
        proposal.changes.some(
          (change) =>
            (change.target === 'concept' && change.concept_id === conceptId) ||
            (change.target === 'relation' &&
              (change.source_id === conceptId || change.target_id === conceptId)) ||
            (change.target === 'representation' && change.concept_id === conceptId)
        )
      ),
    [proposals.data, conceptId]
  )
}

/** Published Semantic Views the caller can read. */
export function usePublishedViews() {
  return useQuery({
    queryKey: useOntologyKey('semantic-views'),
    queryFn: async () =>
      (await semanticViewsApi.list()).filter((view) => view.active_version !== null),
  })
}

export const PUBLISH_CONFLICT = 'Another release was published. Reload and prepare again.'

/**
 * Why a publish failed, in plain words. A 409 that says the current release
 * moved means someone else published first; a blocked release lists its issue.
 */
export function publishError(error: unknown): string {
  if (error instanceof ApiError && error.status === 409) {
    const issues = (error.body as { detail?: { issues?: unknown } } | undefined)?.detail?.issues
    if (Array.isArray(issues) && typeof issues[0] === 'string') return issues[0]
    if (/current release changed|another release was published/i.test(error.message)) return PUBLISH_CONFLICT
  }
  return error instanceof Error ? error.message : 'The release could not be published'
}
