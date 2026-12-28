import * as React from 'react'
import * as TogglePrimitive from '@radix-ui/react-toggle'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from '@/lib/utils'

// shadcn/ui Toggle with the LakeSpace SPEC "Segment": 22 high, padding 0 8,
// gap 5, radius 6, Caption in text/secondary; on, a white segment with the
// 0 1 2 shadow and Caption/Medium. `outline` is the 26 px bordered toggle.
const toggleVariants = cva(
  "inline-flex items-center justify-center gap-[5px] whitespace-nowrap transition-[color,background-color,box-shadow] outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50 [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-3.5",
  {
    variants: {
      variant: {
        default:
          'rounded-[6px] type-caption text-ink-secondary data-[state=on]:bg-surface data-[state=on]:type-caption-medium data-[state=on]:text-foreground data-[state=on]:shadow-[0_1px_2px_rgb(24_24_27/0.08)]',
        outline:
          'rounded-md border border-input bg-surface type-body text-ink-secondary hover:bg-subtle data-[state=on]:bg-selected data-[state=on]:text-foreground',
      },
      size: {
        default: 'h-[22px] min-w-[22px] px-2',
        sm: 'h-5 min-w-5 px-1.5',
        lg: 'h-[26px] min-w-[26px] px-2.5',
        // In its 2 px track the group is a 32 px shadcn control.
        control: 'h-7 min-w-7 px-2.5',
      },
    },
    defaultVariants: { variant: 'default', size: 'default' },
  }
)

function Toggle({
  className,
  variant,
  size,
  ...props
}: React.ComponentProps<typeof TogglePrimitive.Root> & VariantProps<typeof toggleVariants>) {
  return <TogglePrimitive.Root data-slot='toggle' className={cn(toggleVariants({ variant, size, className }))} {...props} />
}

export { Toggle, toggleVariants }
