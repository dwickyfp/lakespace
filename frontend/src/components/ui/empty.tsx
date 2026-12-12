import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from '@/lib/utils'

// shadcn/ui Empty with the LakeSpace SPEC "Empty state": padding 24 16, gap 10,
// a 36 px radius-10 bg/muted tile with an 18 px icon, a Title/Section heading
// over a Caption 2 apart, then a 26 px action. No box around it.
function Empty({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot='empty'
      className={cn('flex min-w-0 flex-1 flex-col items-center justify-center gap-2.5 px-4 py-6 text-center text-balance', className)}
      {...props}
    />
  )
}

function EmptyHeader({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot='empty-header'
      className={cn('flex max-w-[328px] flex-col items-center gap-2.5 text-center', className)}
      {...props}
    />
  )
}

const emptyMediaVariants = cva(
  'flex shrink-0 items-center justify-center [&_svg]:pointer-events-none [&_svg]:shrink-0',
  {
    variants: {
      variant: {
        default: 'bg-transparent',
        icon: "size-9 rounded-lg bg-muted text-ink-secondary [&_svg:not([class*='size-'])]:size-[18px]",
        error: "size-9 rounded-lg bg-status-danger-bg text-destructive [&_svg:not([class*='size-'])]:size-[18px]",
      },
    },
    defaultVariants: { variant: 'default' },
  }
)

function EmptyMedia({
  className,
  variant = 'default',
  ...props
}: React.ComponentProps<'div'> & VariantProps<typeof emptyMediaVariants>) {
  return (
    <div
      data-slot='empty-icon'
      data-variant={variant}
      className={cn(emptyMediaVariants({ variant, className }))}
      {...props}
    />
  )
}

function EmptyTitle({ className, ...props }: React.ComponentProps<'p'>) {
  return <p data-slot='empty-title' className={cn('type-title-section text-balance text-foreground', className)} {...props} />
}

function EmptyDescription({ className, ...props }: React.ComponentProps<'p'>) {
  return (
    <p
      data-slot='empty-description'
      className={cn(
        '-mt-2 type-caption text-balance text-muted-foreground [&>a]:underline [&>a]:underline-offset-4 [&>a:hover]:text-lake',
        className
      )}
      {...props}
    />
  )
}

function EmptyContent({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot='empty-content'
      className={cn('flex w-full max-w-[328px] min-w-0 flex-col items-center gap-2 text-balance', className)}
      {...props}
    />
  )
}

export { Empty, EmptyHeader, EmptyTitle, EmptyDescription, EmptyContent, EmptyMedia }
