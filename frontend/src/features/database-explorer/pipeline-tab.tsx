import { Pause, Play, RefreshCw, Terminal } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { pipelineState } from './helpers'
import { DetailCard, ObjectBody, PropertyList } from './object-header'
import type { StreamPipelineSummary } from './types'

/** `auto` → `Auto`, `up_to_date` → `Up to date`; a dash when the pipeline has not said. */
function word(value: string | null | undefined): string {
  if (!value) return '—'
  const text = value.toLowerCase().replace(/_/g, ' ')
  return text.charAt(0).toUpperCase() + text.slice(1)
}

function seconds(value: number | null | undefined): string {
  if (value == null) return '—'
  return value === 1 ? '1 second' : `${value.toLocaleString('en-US')} seconds`
}

/**
 * A stream pipeline's Pipeline tab: how it keeps its target, from
 * `SHOW STREAM PIPELINES` as the caller's role sees it, and the statements
 * that manage it, opened in a worksheet rather than run from here.
 */
export function PipelineTab({
  qualified,
  pipeline,
  onQuery,
}: {
  qualified: string
  pipeline: StreamPipelineSummary
  onQuery?: (sql: string) => void
}) {
  const statement = (verb: string) => `ALTER STREAM PIPELINE ${qualified} ${verb};`
  return (
    <ObjectBody tab>
      <DetailCard title='How it runs'>
        <PropertyList
          items={[
            ['State', pipelineState(pipeline)],
            ['Refresh mode', word(pipeline.refresh_mode)],
            ['Requested mode', word(pipeline.requested_mode)],
            ['Primary key', pipeline.primary_key || '—'],
            ['Check interval', seconds(pipeline.check_interval_seconds)],
            ['Lag', seconds(pipeline.lag_seconds)],
            ['Last run', word(pipeline.last_state)],
            ['Last run mode', word(pipeline.last_refresh_mode)],
            ['Last run reason', word(pipeline.refresh_reason)],
          ]}
        />
      </DetailCard>
      <DetailCard title='Options'>
        <PropertyList
          items={[
            ['Schema evolution', pipeline.schema_evolution ?? '—'],
            ['Auto compact', pipeline.auto_compact ?? '—'],
            ['Compact every', pipeline.compact_every != null ? `${pipeline.compact_every} runs` : '—'],
          ]}
        />
      </DetailCard>
      {onQuery ? (
        <DetailCard title='Manage'>
          <div className='flex flex-wrap gap-2'>
            <Button variant='outline' size='sm' onClick={() => onQuery(`DESCRIBE STREAM PIPELINE ${qualified};`)}>
              <Terminal />
              Describe
            </Button>
            <Button variant='outline' size='sm' onClick={() => onQuery(statement('REFRESH'))}>
              <RefreshCw />
              Refresh now
            </Button>
            {pipeline.suspended ? (
              <Button variant='outline' size='sm' onClick={() => onQuery(statement('RESUME'))}>
                <Play />
                Resume
              </Button>
            ) : (
              <Button variant='outline' size='sm' onClick={() => onQuery(statement('SUSPEND'))}>
                <Pause />
                Suspend
              </Button>
            )}
          </div>
        </DetailCard>
      ) : null}
    </ObjectBody>
  )
}
