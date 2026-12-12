import { cn } from '@/lib/utils'

// shadcn/ui Kbd with the LakeSpace SPEC "Kbd": 16 high, padding 0 5, radius 5,
// bg/muted, Caption in text/muted ("⌘K"). Inside a tooltip it takes the
// tooltip's inverted colours.
function Kbd({ className, ...props }: React.ComponentProps<'kbd'>) {
  return (
    <kbd
      data-slot='kbd'
      className={cn(
        'pointer-events-none inline-flex h-4 w-fit min-w-4 shrink-0 items-center justify-center gap-0.5 rounded-[5px] bg-muted px-[5px] font-sans type-caption text-muted-foreground select-none',
        "[&_svg:not([class*='size-'])]:size-3",
        '[[data-slot=tooltip-content]_&]:bg-background/20 [[data-slot=tooltip-content]_&]:text-background',
        className
      )}
      {...props}
    />
  )
}

function KbdGroup({ className, ...props }: React.ComponentProps<'kbd'>) {
  return <kbd data-slot='kbd-group' className={cn('inline-flex items-center gap-1', className)} {...props} />
}

export { Kbd, KbdGroup }
