import { useEffect, useState } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import { Layers, Network, Plus, X } from 'lucide-react'
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '@/components/ui/select'
import { semanticViewsApi } from '@/features/intelligence/semantic-views-api'
import { SectionHeading } from '@/features/intelligence/lake-kit'
import { Segmented } from '@/features/native-dataviz/lake-kit'
import { ontologyApi, type Ontology } from '@/features/ontology/api'
import { useAuthStore } from '@/stores/auth-store'
import {
  agentsApi,
  type AgentContext,
  type AgentContextPreview,
  type AgentCreateInput,
  type OntologyPin,
  type ViewPin,
} from '../api'

type SetDraft = <K extends keyof AgentCreateInput>(key: K, value: AgentCreateInput[K]) => void
type Mode = 'LEGACY' | 'EXPLICIT'

/** Query keys carry the security epoch, so a role switch never shows another role's ontologies. */
function useContextKey(...parts: unknown[]): unknown[] {
  const epoch = useAuthStore((state) => state.securityEpoch)
  return ['agent-context', epoch, ...parts]
}

const OPTION_CLASS =
  'flex h-7 w-full items-center gap-2 rounded-md px-2 text-start type-body hover:bg-hover focus-visible:bg-hover focus-visible:outline-none'

/** A popover list of choices, the way Configuration › Data adds a view. */
function AddMenu({
  label,
  listLabel,
  empty,
  loading,
  items,
  onPick,
  icon: Icon,
}: {
  label: string
  listLabel: string
  empty: string
  loading: boolean
  items: { id: string; name: string }[]
  onPick: (id: string) => void
  icon: typeof Layers
}) {
  const [open, setOpen] = useState(false)
  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <Button variant='outline' size='sm'>
          <Plus />
          {label}
        </Button>
      </PopoverTrigger>
      <PopoverContent align='end' className='w-72 p-1'>
        {loading ? <p className='px-2 py-1.5 type-caption text-muted-foreground'>Loading</p> : null}
        {!loading && !items.length ? (
          <p className='px-2 py-1.5 type-caption text-muted-foreground'>{empty}</p>
        ) : null}
        <ul role='listbox' aria-label={listLabel}>
          {items.map((item) => (
            <li key={item.id}>
              <button
                type='button'
                role='option'
                aria-selected={false}
                className={OPTION_CLASS}
                onClick={() => {
                  onPick(item.id)
                  setOpen(false)
                }}
              >
                <Icon aria-hidden='true' className='size-3.5 text-muted-foreground' />
                <span className='min-w-0 flex-1 truncate'>{item.name}</span>
              </button>
            </li>
          ))}
        </ul>
      </PopoverContent>
    </Popover>
  )
}

/** One pinned ontology: its published releases, the current one chosen by default. */
function OntologyPinRow({
  pin,
  ontology,
  onChange,
  onRemove,
}: {
  pin: OntologyPin
  ontology: Ontology | undefined
  onChange: (pin: OntologyPin) => void
  onRemove: () => void
}) {
  const label = ontology?.label ?? pin.ontology_id
  const releases = useQuery({
    queryKey: useContextKey('releases', pin.ontology_id),
    queryFn: () => ontologyApi.releases(pin.ontology_id),
  })
  const current = useQuery({
    queryKey: useContextKey('releases', pin.ontology_id, 'current'),
    queryFn: () => ontologyApi.currentRelease(pin.ontology_id),
  })
  const currentId = current.data?.release?.id ?? null
  // A newly added ontology takes its current release.
  useEffect(() => {
    if (!pin.release_id && currentId) onChange({ ...pin, release_id: currentId })
  }, [pin, currentId, onChange])
  const published = (releases.data ?? [])
    .filter((release) => release.status === 'PUBLISHED')
    .sort((a, b) => b.sequence - a.sequence)
  const known = published.some((release) => release.id === pin.release_id)
  const selectId = `context-release-${pin.ontology_id}`
  return (
    <li className='flex min-h-[52px] flex-wrap items-center gap-x-3 gap-y-1.5 border-b border-divider px-3 py-2 last:border-0'>
      <span className='flex min-w-0 flex-1 basis-40 items-center gap-2'>
        <Network aria-hidden='true' className='size-3.5 shrink-0 text-ink-secondary' />
        <span className='truncate type-body-medium text-foreground'>{label}</span>
      </span>
      {releases.isSuccess && current.isSuccess && !published.length ? (
        <span className='type-caption text-muted-foreground'>No published release yet</span>
      ) : (
        <div className='flex items-center gap-2'>
          <Label htmlFor={selectId} className='type-caption text-ink-secondary'>Release</Label>
          <Select
            value={pin.release_id}
            onValueChange={(release_id) => onChange({ ...pin, release_id })}
          >
            <SelectTrigger id={selectId} aria-label={`Release of ${label}`} className='w-48'>
              <SelectValue placeholder={releases.isPending ? 'Loading releases' : 'Choose a release'} />
            </SelectTrigger>
            <SelectContent>
              {pin.release_id && !known ? (
                <SelectItem value={pin.release_id}>{pin.release_id}</SelectItem>
              ) : null}
              {published.map((release) => (
                <SelectItem key={release.id} value={release.id}>
                  v{release.sequence} · {release.id}
                  {release.id === currentId ? ' (current)' : ''}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      )}
      <Button variant='ghost' size='icon-sm' aria-label={`Remove ${label}`} onClick={onRemove}>
        <X />
      </Button>
    </li>
  )
}

/** One pinned Semantic View and the version the agent answers from. */
function ViewPinRow({
  pin,
  name,
  onChange,
  onRemove,
}: {
  pin: ViewPin
  name: string
  onChange: (pin: ViewPin) => void
  onRemove: () => void
}) {
  const detail = useQuery({
    queryKey: useContextKey('view', pin.view_id),
    queryFn: () => semanticViewsApi.get(pin.view_id),
  })
  // Published versions only: the active one and earlier ones still readable.
  const versions = (detail.data?.versions ?? [])
    .filter((item) => item.status === 'ACTIVE' || item.status === 'DEPRECATED')
    .sort((a, b) => b.version - a.version)
  const known = versions.some((item) => item.version === pin.version)
  const selectId = `context-view-${pin.view_id}`
  return (
    <li className='flex min-h-[52px] flex-wrap items-center gap-x-3 gap-y-1.5 border-b border-divider px-3 py-2 last:border-0'>
      <span className='flex min-w-0 flex-1 basis-40 items-center gap-2'>
        <Layers aria-hidden='true' className='size-3.5 shrink-0 text-ink-secondary' />
        <span className='truncate type-body-medium text-foreground'>{name}</span>
      </span>
      <div className='flex items-center gap-2'>
        <Label htmlFor={selectId} className='type-caption text-ink-secondary'>Version</Label>
        <Select
          value={String(pin.version)}
          onValueChange={(value) => onChange({ ...pin, version: Number(value) })}
        >
          <SelectTrigger id={selectId} aria-label={`Version of ${name}`} className='w-36'>
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {known ? null : <SelectItem value={String(pin.version)}>Version {pin.version}</SelectItem>}
            {versions.map((item) => (
              <SelectItem key={item.version} value={String(item.version)}>
                Version {item.version}
                {item.version === detail.data?.active_version ? ' (active)' : ''}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      <Button variant='ghost' size='icon-sm' aria-label={`Remove ${name}`} onClick={onRemove}>
        <X />
      </Button>
    </li>
  )
}

/** The resolution code in plain words. */
function resolutionText(
  resolution: NonNullable<AgentContextPreview['resolution']>,
  ontologyLabel: (id: string) => string
): string | null {
  switch (resolution.code) {
    case 'RESOLVED_DEFINITION': {
      const named = resolution.concepts
        .map((concept) => `${concept.label} (${ontologyLabel(concept.ontology_id)})`)
        .join(', ')
      return `Answers with ${named}`
    }
    case 'CLARIFICATION_REQUIRED': {
      const candidates = resolution.ambiguities
        .flatMap((item) => item.candidates)
        .map((candidate) => `${candidate.label} (${ontologyLabel(candidate.ontology_id)})`)
      return `Will ask which one is meant: ${candidates.join(', ')}`
    }
    case 'NO_GROUNDED_CONCEPT':
      return 'Names no business term this agent knows; it will not query'
    case 'CONTEXT_UNAVAILABLE':
      return "Your role cannot read this agent's ontologies"
    default:
      return null
  }
}

/** Try a question against the unsaved context: what it answers from and how the terms resolve. */
function ContextPreview({
  agentId,
  context,
  viewName,
}: {
  agentId: string
  context: AgentContext
  viewName: (id: string) => string
}) {
  const [text, setText] = useState('')
  const preview = useMutation({
    mutationFn: () =>
      agentsApi.previewContext({ agent_id: agentId, agent_context: context, text: text.trim() }),
  })
  // An edit to the pins makes a shown preview stale.
  const serialized = JSON.stringify(context)
  const { reset } = preview
  useEffect(() => {
    reset()
  }, [serialized, reset])
  const result = preview.data
  const labels = new Map((result?.scope.ontologies ?? []).map((item) => [item.ontology_id, item.label]))
  const ontologyLabel = (id: string) => labels.get(id) ?? id
  const resolved = result?.resolution ? resolutionText(result.resolution, ontologyLabel) : null
  const withheld = result?.scope.withheld_ontologies ?? 0
  return (
    <section aria-label='Preview' className='flex flex-col gap-3 rounded-xl border border-border bg-surface px-4 py-3.5'>
      <form
        className='flex flex-wrap items-end gap-2'
        onSubmit={(event) => {
          event.preventDefault()
          preview.mutate()
        }}
      >
        <div className='grid min-w-56 flex-1 gap-1.5'>
          <Label htmlFor='context-question'>Try a question</Label>
          <Input
            id='context-question'
            value={text}
            maxLength={2000}
            placeholder='What was net revenue last month?'
            onChange={(event) => setText(event.target.value)}
          />
        </div>
        <Button type='submit' variant='outline' disabled={preview.isPending}>
          {preview.isPending ? 'Previewing' : 'Preview'}
        </Button>
      </form>
      {preview.isError ? (
        <p role='alert' className='type-caption text-status-danger'>{preview.error.message}</p>
      ) : null}
      {result ? (
        <div className='flex flex-col gap-1.5' aria-live='polite'>
          {resolved ? <p className='type-body-medium text-foreground'>{resolved}</p> : null}
          <p className='type-caption text-ink-secondary'>
            Ontologies:{' '}
            {result.scope.ontologies?.length
              ? result.scope.ontologies.map((item) => `${item.label} (${item.release_id})`).join(', ')
              : 'none'}
          </p>
          <p className='type-caption text-ink-secondary'>
            Semantic Views:{' '}
            {result.scope.semantic_views?.length
              ? result.scope.semantic_views.map((item) => `${viewName(item.view_id)} version ${item.version}`).join(', ')
              : 'none'}
          </p>
          {withheld > 0 ? (
            <p className='type-caption text-muted-foreground'>
              {withheld} {withheld === 1 ? 'ontology' : 'ontologies'} hidden from your role
            </p>
          ) : null}
        </div>
      ) : null}
    </section>
  )
}

const EMPTY_CONTEXT: AgentContext = { context_mode: 'EXPLICIT', ontology_pins: [], semantic_views: [] }

/**
 * Configuration › Data › Business context. Legacy answers from the
 * deployment's current ontology release and the bound views; Explicit pins
 * ontology releases and exact Semantic View versions, and the pinned views
 * become the agent's views.
 */
export function AgentContextConfig({
  agentId,
  draft,
  set,
}: {
  agentId: string
  draft: AgentCreateInput
  set: SetDraft
}) {
  const context = draft.agent_context?.context_mode === 'EXPLICIT' ? draft.agent_context : null
  const mode: Mode = context ? 'EXPLICIT' : 'LEGACY'
  const [confirming, setConfirming] = useState(false)
  const views = useQuery({ queryKey: ['semantic-views'], queryFn: semanticViewsApi.list })
  const ontologies = useQuery({
    queryKey: useContextKey('ontologies'),
    queryFn: ontologyApi.ontologies,
    enabled: mode === 'EXPLICIT',
  })
  const pins = context?.ontology_pins ?? []
  const viewPins = context?.semantic_views ?? []

  // In Explicit mode the agent's views are exactly the pinned ones.
  const save = (next: AgentContext) => {
    set('agent_context', next)
    set('semantic_view_ids', next.semantic_views.map((pin) => pin.view_id))
  }
  const choose = (next: Mode) => {
    if (next === mode) return
    if (next === 'LEGACY') {
      if (pins.length || viewPins.length) setConfirming(true)
      else set('agent_context', null)
      return
    }
    // Explicit starts from the views the agent already uses, at their active versions.
    const start = (draft.semantic_view_ids ?? []).flatMap((id) => {
      const active = views.data?.find((view) => view.id === id)?.active_version
      return active ? [{ view_id: id, version: active }] : []
    })
    save({ ...EMPTY_CONTEXT, semantic_views: start })
  }
  const toLegacy = () => {
    set('agent_context', null)
    setConfirming(false)
  }

  const ontologyName = (id: string) => ontologies.data?.find((item) => item.id === id)?.label ?? id
  const viewName = (id: string) => views.data?.find((view) => view.id === id)?.name ?? id
  const addableOntologies = (ontologies.data ?? [])
    .filter((item) => item.status === 'ACTIVE' && !pins.some((pin) => pin.ontology_id === item.id))
    .map((item) => ({ id: item.id, name: item.label }))
  const addableViews = (views.data ?? [])
    .filter((view) => view.status === 'ACTIVE' && view.active_version !== null
      && !viewPins.some((pin) => pin.view_id === view.id))
    .map((view) => ({ id: view.id, name: view.name }))

  return (
    <section aria-label='Business context' className='flex flex-col gap-3'>
      <SectionHeading
        as='h3'
        title='Business context'
        description='The business definitions and Semantic View versions the agent answers from.'
        right={
          <Segmented<Mode>
            label='Business context'
            value={mode}
            onChange={choose}
            items={[
              { value: 'LEGACY', label: 'Legacy' },
              { value: 'EXPLICIT', label: 'Explicit' },
            ]}
          />
        }
      />
      {context ? (
        <>
          <SectionHeading
            as='h3'
            title='Ontologies'
            count={pins.length}
            description='One published release per ontology. Without one, the agent answers from its views only.'
            right={
              <AddMenu
                label='Add ontology'
                listLabel='Ontologies'
                empty='No more ontologies your role can read.'
                loading={ontologies.isPending}
                items={addableOntologies}
                icon={Network}
                onPick={(id) =>
                  save({ ...context, ontology_pins: [...pins, { ontology_id: id, release_id: '' }] })
                }
              />
            }
          />
          {ontologies.isError ? (
            <p role='alert' className='type-caption text-status-danger'>Could not load ontologies.</p>
          ) : null}
          {pins.length ? (
            <ul aria-label='Pinned ontologies' className='overflow-hidden rounded-xl border border-border bg-surface'>
              {pins.map((pin, index) => (
                <OntologyPinRow
                  key={pin.ontology_id}
                  pin={pin}
                  ontology={ontologies.data?.find((item) => item.id === pin.ontology_id)}
                  onChange={(next) =>
                    save({ ...context, ontology_pins: pins.map((item, at) => (at === index ? next : item)) })
                  }
                  onRemove={() =>
                    save({ ...context, ontology_pins: pins.filter((_, at) => at !== index) })
                  }
                />
              ))}
            </ul>
          ) : (
            <p className='type-caption text-muted-foreground'>No ontology pinned.</p>
          )}

          <SectionHeading
            as='h3'
            title='Semantic Views'
            count={viewPins.length}
            description='The exact view versions the agent queries.'
            right={
              <AddMenu
                label='Add view'
                listLabel='Semantic views'
                empty='No more published views.'
                loading={views.isPending}
                items={addableViews}
                icon={Layers}
                onPick={(id) => {
                  const version = views.data?.find((view) => view.id === id)?.active_version
                  if (version) save({ ...context, semantic_views: [...viewPins, { view_id: id, version }] })
                }}
              />
            }
          />
          {viewPins.length ? (
            <ul aria-label='Pinned views' className='overflow-hidden rounded-xl border border-border bg-surface'>
              {viewPins.map((pin, index) => (
                <ViewPinRow
                  key={pin.view_id}
                  pin={pin}
                  name={viewName(pin.view_id)}
                  onChange={(next) =>
                    save({ ...context, semantic_views: viewPins.map((item, at) => (at === index ? next : item)) })
                  }
                  onRemove={() =>
                    save({ ...context, semantic_views: viewPins.filter((_, at) => at !== index) })
                  }
                />
              ))}
            </ul>
          ) : (
            <p className='type-caption text-muted-foreground'>No view pinned.</p>
          )}

          <ContextPreview agentId={agentId} context={context} viewName={viewName} />
          {pins.some((pin) => !pin.release_id) ? (
            <p className='type-caption text-muted-foreground'>
              Choose a release for {pins.filter((pin) => !pin.release_id).map((pin) => ontologyName(pin.ontology_id)).join(', ')} before saving.
            </p>
          ) : null}
        </>
      ) : (
        <p className='type-caption text-muted-foreground'>
          The agent answers from the current published ontology and the Semantic Views below.
        </p>
      )}

      <AlertDialog open={confirming} onOpenChange={setConfirming}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Switch to Legacy</AlertDialogTitle>
            <AlertDialogDescription>
              The pinned ontology releases and view versions are cleared. The agent then answers
              from the current published ontology and its Semantic Views.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction onClick={toLegacy}>Clear pins</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </section>
  )
}
