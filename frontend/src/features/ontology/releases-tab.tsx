import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import {
  CircleCheck,
  CirclePlus,
  CircleX,
  PackageCheck,
  PenLine,
  TriangleAlert,
  type LucideIcon,
} from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import { EmptyState } from '@/components/ui/empty-state'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { LoadingLines } from '@/components/ui/loading-overlay'
import { StatusBadge } from '@/components/ui/status-badge'
import { Textarea } from '@/components/ui/textarea'
import { cn } from '@/lib/utils'
import { LEGACY_ONTOLOGY, ontologyApi, operationId, type ReleaseSummary } from './api'
import {
  formatDate,
  publishError,
  useCanRelease,
  useIsAdmin,
  useOntologyId,
  useOntologyKey,
  useSelectedOntology,
} from './model'

const STATUS_LABEL: Record<ReleaseSummary['status'], string> = {
  PREPARED: 'Ready to publish',
  BLOCKED: 'Blocked',
  PUBLISHED: 'Published',
}

function counts(release: ReleaseSummary): string {
  const parts: [keyof ReleaseSummary['member_counts'], string][] = [
    ['concept', 'concept'],
    ['relation', 'link'],
    ['representation', 'metric binding'],
    ['domain', 'domain'],
  ]
  return parts
    .map(([key, noun]) => {
      const value = release.member_counts[key] ?? 0
      return `${value} ${noun}${value === 1 ? '' : 's'}`
    })
    .join(', ')
}

export function ReleasesTab() {
  const isAdmin = useIsAdmin()
  const ontologyId = useOntologyId()
  const ontology = useSelectedOntology()
  const canRelease = useCanRelease()
  const queryClient = useQueryClient()
  const prefix = useOntologyKey()
  const [note, setNote] = useState('')
  const [rollbackTo, setRollbackTo] = useState<ReleaseSummary | null>(null)
  const current = useQuery({
    queryKey: useOntologyKey('releases', ontologyId, 'current'),
    queryFn: () => ontologyApi.currentRelease(ontologyId),
  })
  const releases = useQuery({
    queryKey: useOntologyKey('releases', ontologyId),
    queryFn: () => ontologyApi.releases(ontologyId),
  })
  const refresh = () => queryClient.invalidateQueries({ queryKey: prefix })
  const onError = (error: Error) => toast.error(error.message)

  // The release as Ossie 0.1.1 documents: any OSI reader sees official meanings, LakeSpace reads it
  // back without loss.
  const exportOsi = useMutation({
    mutationFn: ontologyApi.exportOsi,
    onSuccess: (exported) => {
      const blob = new Blob([JSON.stringify(exported, null, 2)], { type: 'application/json' })
      const link = document.createElement('a')
      link.href = URL.createObjectURL(blob)
      link.download = `${exported.release_id}-osi.json`
      link.click()
      URL.revokeObjectURL(link.href)
      toast.success(
        `${exported.documents.length} OSI document${exported.documents.length === 1 ? '' : 's'} exported${exported.complete ? '' : ' (only what you can see)'}`
      )
    },
    onError: (error: Error) => toast.error(error.message),
  })
  const prepare = useMutation({
    mutationFn: () => ontologyApi.prepareRelease(ontologyId, note.trim()),
    onSuccess: (release) => {
      setNote('')
      toast[release.status === 'BLOCKED' ? 'error' : 'success'](
        release.status === 'BLOCKED'
          ? `${release.id} is blocked; fix the issues listed under it`
          : `${release.id} is ready to publish`
      )
      refresh()
    },
    onError,
  })
  const currentId = current.data?.release?.id ?? null
  const publish = useMutation({
    // One operation id per click; the base is the live release this page showed.
    mutationFn: (releaseId: string) =>
      ontologyApi.publishRelease(ontologyId, releaseId, {
        operation_id: operationId(),
        expected_base_release_id: currentId,
      }),
    onSuccess: (release) => {
      toast.success(`${release.id} is now used by Studio`)
      refresh()
    },
    onError: (error: Error) => toast.error(publishError(error)),
  })
  const drafts = (releases.data ?? []).filter((release) => release.status !== 'PUBLISHED')
  const published = (releases.data ?? []).filter((release) => release.status === 'PUBLISHED')
  // One primary button per view: the newest draft that can still be published.
  const primaryDraft = drafts.find(
    (release) => release.status === 'PREPARED' && release.base_release_id === currentId
  )

  return (
    <div className='flex max-w-[760px] flex-col gap-3.5'>
      <section aria-label='Live release' className='flex flex-col gap-0.5'>
        {current.isLoading ? (
          <LoadingLines rows={2} />
        ) : current.data?.release ? (
          <>
            <p className='type-body text-foreground'>
              {ontologyId === LEGACY_ONTOLOGY ? 'Studio uses' : 'The current release is'}{' '}
              <span className='type-body-medium'>{current.data.release.id}</span>,
              published {formatDate(current.data.release.published_at)}
            </p>
            <p className='type-caption text-muted-foreground'>{counts(current.data.release)}</p>
            {current.data.reason && current.data.previous_release_id ? (
              <p className='type-caption text-muted-foreground'>
                Replaced {current.data.previous_release_id}: {current.data.reason}
              </p>
            ) : null}
          </>
        ) : (
          <p className='type-body text-muted-foreground'>
            No release is published, so Studio answers metric questions without business
            definitions.
          </p>
        )}
      </section>

      {ontology?.status === 'ARCHIVED' ? (
        <p className='type-caption text-muted-foreground'>
          This ontology is archived. Its releases stay readable and take no new changes.
        </p>
      ) : canRelease ? (
        <div className='flex flex-wrap items-end gap-2'>
          <div className='grid min-w-56 flex-1 gap-1.5 sm:max-w-md'>
            <Label htmlFor='release-note'>Release note</Label>
            <Input
              id='release-note'
              value={note}
              placeholder='What this release changes'
              onChange={(event) => setNote(event.target.value)}
            />
          </div>
          <Button variant='outline' size='lg' disabled={prepare.isPending} onClick={() => prepare.mutate()}>
            {prepare.isPending ? 'Preparing' : 'Prepare a release'}
          </Button>
          {isAdmin && ontologyId === LEGACY_ONTOLOGY ? (
            <Button variant='ghost' size='lg' disabled={exportOsi.isPending} onClick={() => exportOsi.mutate()}>
              {exportOsi.isPending ? 'Exporting' : 'Export as OSI'}
            </Button>
          ) : null}
        </div>
      ) : (
        <p className='type-caption text-muted-foreground'>
          {ontologyId === LEGACY_ONTOLOGY
            ? 'ACCOUNTADMIN prepares and publishes releases after the stewards approve the changes.'
            : 'ACCOUNTADMIN or a steward role of this ontology prepares and publishes its releases.'}
        </p>
      )}

      {releases.isLoading ? (
        <LoadingLines rows={4} />
      ) : releases.isError ? (
        <EmptyState
          variant='error'
          icon={PackageCheck}
          title='Releases could not be loaded'
          description={releases.error.message}
          action={<Button variant='outline' onClick={() => releases.refetch()}>Try again</Button>}
        />
      ) : !releases.data?.length ? (
        <EmptyState
          icon={PackageCheck}
          title='No releases yet'
          description='A release freezes the approved definitions so every answer can be traced to them.'
        />
      ) : (
        <>
          {drafts.map((release) => {
            const stale = release.status === 'PREPARED' && release.base_release_id !== currentId
            const isPrimary = release === primaryDraft
            return (
              <article
                key={release.id}
                aria-label={`${release.id} draft`}
                className={cn(
                  'flex flex-col gap-2 rounded-xl px-4 py-3.5',
                  isPrimary ? 'border-[1.5px] border-lake' : 'border border-border'
                )}
              >
                <div className='flex items-center gap-2'>
                  <p className='min-w-0 flex-1 truncate type-body-medium text-foreground'>
                    {release.id} · draft
                  </p>
                  <StatusBadge tone={release.status === 'BLOCKED' ? 'danger' : 'info'}>
                    {release.status === 'BLOCKED' ? STATUS_LABEL.BLOCKED : 'Not published'}
                  </StatusBadge>
                </div>
                {release.note ? (
                  <ReleaseLine icon={PenLine}>{release.note}</ReleaseLine>
                ) : null}
                <ReleaseLine icon={CirclePlus} tone='success'>
                  {counts(release)}
                </ReleaseLine>
                {release.issues?.map((issue) => (
                  <ReleaseLine key={issue} icon={CircleX} tone='danger'>
                    {issue}
                  </ReleaseLine>
                ))}
                {release.warnings?.map((warning) => (
                  <ReleaseLine key={warning} icon={TriangleAlert} tone='warning'>
                    {warning}
                  </ReleaseLine>
                ))}
                {release.status === 'PREPARED' && !release.issues?.length ? (
                  <p className='flex items-center gap-2 type-caption text-ink-secondary'>
                    <CircleCheck aria-hidden='true' className='size-3.5 shrink-0 text-status-success' />
                    Checks passed · prepared by {release.actor.principal},{' '}
                    {formatDate(release.created_at)}
                  </p>
                ) : null}
                {canRelease && release.status === 'PREPARED' ? (
                  <div className='flex flex-wrap items-center gap-2 pt-1'>
                    <Button
                      size='sm'
                      variant={isPrimary ? 'default' : 'outline'}
                      disabled={stale || publish.isPending}
                      onClick={() => publish.mutate(release.id)}
                    >
                      Publish
                    </Button>
                    {stale ? (
                      <span className='type-caption text-muted-foreground'>
                        Another release was published after this one was prepared. Prepare again.
                      </span>
                    ) : null}
                  </div>
                ) : null}
              </article>
            )
          })}

          {published.length > 0 ? (
            <section aria-labelledby='published-releases' className='flex flex-col gap-2'>
              <h3 id='published-releases' className='type-title-section text-foreground'>
                Published
              </h3>
              <ul className='overflow-hidden rounded-xl border border-border'>
                {published.map((release) => (
                  <li
                    key={release.id}
                    className='flex min-h-[52px] items-center gap-3 border-b border-divider px-3.5 py-2 last:border-0'
                  >
                    <span className='w-8 shrink-0 type-body text-ink-secondary tabular-nums'>
                      v{release.sequence}
                    </span>
                    <div className='flex min-w-0 flex-1 flex-col'>
                      <span className='truncate type-body text-foreground'>
                        {release.note || release.id}
                      </span>
                      <span className='truncate type-caption text-muted-foreground'>
                        {release.id} · {counts(release)} · {release.actor.principal},{' '}
                        {formatDate(release.published_at)}
                      </span>
                    </div>
                    {release.id === currentId ? (
                      <StatusBadge tone='success'>Live</StatusBadge>
                    ) : canRelease ? (
                      <Button size='sm' variant='ghost' onClick={() => setRollbackTo(release)}>
                        Roll back
                      </Button>
                    ) : null}
                  </li>
                ))}
              </ul>
            </section>
          ) : null}
        </>
      )}

      <RollbackDialog
        ontologyId={ontologyId}
        release={rollbackTo}
        onClose={() => setRollbackTo(null)}
        onDone={refresh}
      />
    </div>
  )
}

function ReleaseLine({
  icon: Icon,
  tone,
  children,
}: {
  icon: LucideIcon
  tone?: 'success' | 'danger' | 'warning'
  children: React.ReactNode
}) {
  return (
    <p className='flex items-start gap-2 type-body text-foreground'>
      <Icon
        aria-hidden='true'
        className={cn(
          'mt-px size-3.5 shrink-0',
          tone === 'success' && 'text-status-success',
          tone === 'danger' && 'text-status-danger',
          tone === 'warning' && 'text-status-warning',
          !tone && 'text-ink-secondary'
        )}
      />
      <span className='min-w-0'>{children}</span>
    </p>
  )
}

function RollbackDialog({
  ontologyId,
  release,
  onClose,
  onDone,
}: {
  ontologyId: string
  release: ReleaseSummary | null
  onClose: () => void
  onDone: () => void
}) {
  const [reason, setReason] = useState('')
  const rollback = useMutation({
    mutationFn: () => ontologyApi.rollback(ontologyId, release!.id, reason.trim()),
    onSuccess: () => {
      toast.success(`Studio uses ${release!.id} again`)
      setReason('')
      onDone()
      onClose()
    },
    onError: (error: Error) => toast.error(error.message),
  })
  return (
    <Dialog open={release !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className='sm:max-w-lg'>
        <DialogHeader>
          <DialogTitle>Use {release?.id} again</DialogTitle>
          <DialogDescription>
            Studio answers new questions with this release. Earlier answers keep the release they
            used, and no approved version is deleted.
          </DialogDescription>
        </DialogHeader>
        <div className='grid gap-1.5'>
          <Label htmlFor='rollback-reason'>Reason</Label>
          <Textarea
            id='rollback-reason'
            rows={3}
            value={reason}
            onChange={(event) => setReason(event.target.value)}
          />
        </div>
        <DialogFooter>
          <Button variant='outline' onClick={onClose}>
            Cancel
          </Button>
          <Button disabled={!reason.trim() || rollback.isPending} onClick={() => rollback.mutate()}>
            {rollback.isPending ? 'Switching' : 'Use this release'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
