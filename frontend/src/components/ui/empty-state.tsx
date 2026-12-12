import type { LucideIcon } from 'lucide-react'
import { cn } from '@/lib/utils'
import { Empty, EmptyDescription, EmptyMedia, EmptyTitle } from '@/components/ui/empty'

type EmptyStateProps = React.ComponentProps<'div'> & {
  icon?: LucideIcon
  title: string
  /** Why the view is empty. A cause, not a restatement of "no data". */
  description?: string
  /** The next step. Omit only when no action genuinely exists. */
  action?: React.ReactNode
  /** `error` keeps the same structure but signals a failed load. */
  variant?: 'default' | 'error'
}

// SPEC "Empty state", composed from the shadcn/ui Empty parts (empty.tsx):
// padding 24 16, gap 10, a 36 px r10 icon tile, a Title/Section heading and a
// caption, then the action. No box around it.
function EmptyState({
  icon: Icon,
  title,
  description,
  action,
  variant = 'default',
  className,
  ...props
}: EmptyStateProps) {
  return (
    <Empty
      data-slot='empty-state'
      data-variant={variant}
      role={variant === 'error' ? 'alert' : undefined}
      className={cn('flex-none', className)}
      {...props}
    >
      {Icon ? (
        <EmptyMedia aria-hidden='true' variant={variant === 'error' ? 'error' : 'icon'}>
          <Icon />
        </EmptyMedia>
      ) : null}
      {/* The frame's 360 wide state less its 16 px sides. A one-line cause
          stays one line; a longer one wraps into even lines, not a ragged
          third word on its own. */}
      <div className='flex max-w-[328px] flex-col items-center gap-0.5'>
        <EmptyTitle>{title}</EmptyTitle>
        {description ? <EmptyDescription className='mt-0'>{description}</EmptyDescription> : null}
      </div>
      {action ? <div className='flex items-center gap-2'>{action}</div> : null}
    </Empty>
  )
}

export { EmptyState }
