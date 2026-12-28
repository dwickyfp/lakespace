import * as React from 'react'
import { cva, type VariantProps } from 'class-variance-authority'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Textarea } from '@/components/ui/textarea'

// shadcn/ui Input group with the LakeSpace SPEC "Input" (26 high, padding 0 8,
// gap 6, radius 8, a 13 px icon) and its focus: a lake edge and a 3 px lake
// ring at 18 %. `size='field'` is the 28 px form control (SPEC "Field").
const inputGroupVariants = cva(
  [
    'group/input-group relative flex w-full min-w-0 items-center rounded-md border border-input bg-surface transition-[color,box-shadow,border-color] outline-none has-[>textarea]:h-auto',
    'has-[>[data-align=inline-start]]:[&>input]:ps-1.5',
    'has-[>[data-align=inline-end]]:[&>input]:pe-1.5',
    'has-[>[data-align=block-start]]:h-auto has-[>[data-align=block-start]]:flex-col has-[>[data-align=block-start]]:[&>input]:pb-2',
    'has-[>[data-align=block-end]]:h-auto has-[>[data-align=block-end]]:flex-col has-[>[data-align=block-end]]:[&>input]:pt-2',
    'has-[[data-slot=input-group-control]:focus-visible]:border-lake has-[[data-slot=input-group-control]:focus-visible]:ring-[3px] has-[[data-slot=input-group-control]:focus-visible]:ring-lake/18',
    'has-[[data-slot][aria-invalid=true]]:border-destructive',
    'data-[disabled=true]:bg-muted',
  ],
  {
    variants: {
      size: {
        default: 'h-[26px]',
        field: 'h-7',
        // The 32 px shadcn control, with a 16 px icon.
        control: "h-8 [&_[data-slot=input-group-addon]>svg]:size-4",
      },
    },
    defaultVariants: { size: 'default' },
  }
)

function InputGroup({
  className,
  size,
  ...props
}: React.ComponentProps<'div'> & VariantProps<typeof inputGroupVariants>) {
  return <div data-slot='input-group' role='group' className={cn(inputGroupVariants({ size }), className)} {...props} />
}

const inputGroupAddonVariants = cva(
  "flex h-auto cursor-text items-center justify-center gap-1.5 type-body text-muted-foreground select-none group-data-[disabled=true]/input-group:opacity-50 [&>svg:not([class*='size-'])]:size-[13px] [&>svg]:shrink-0",
  {
    variants: {
      align: {
        'inline-start': 'order-first ps-2 has-[>button]:-ms-0.5 has-[>kbd]:-ms-0.5',
        'inline-end': 'order-last pe-2 has-[>button]:-me-1 has-[>kbd]:-me-[3px]',
        'block-start': 'order-first w-full justify-start px-2.5 pt-2 [.border-b]:pb-2',
        'block-end': 'order-last w-full justify-start px-2.5 pb-2 [.border-t]:pt-2',
      },
    },
    defaultVariants: { align: 'inline-start' },
  }
)

function InputGroupAddon({
  className,
  align = 'inline-start',
  ...props
}: React.ComponentProps<'div'> & VariantProps<typeof inputGroupAddonVariants>) {
  return (
    <div
      role='group'
      data-slot='input-group-addon'
      data-align={align}
      className={cn(inputGroupAddonVariants({ align }), className)}
      onClick={(event) => {
        if ((event.target as HTMLElement).closest('button')) return
        event.currentTarget.parentElement?.querySelector('input')?.focus()
      }}
      {...props}
    />
  )
}

const inputGroupButtonVariants = cva('flex items-center gap-1 shadow-none', {
  variants: {
    size: {
      xs: "h-5 rounded-sm px-1.5 type-caption [&>svg:not([class*='size-'])]:size-3",
      sm: 'h-[22px] rounded-md px-2 type-caption-medium',
      'icon-xs': "size-5 rounded-sm p-0 [&>svg:not([class*='size-'])]:size-3",
      'icon-sm': "size-[22px] rounded-md p-0 [&>svg:not([class*='size-'])]:size-[13px]",
    },
  },
  defaultVariants: { size: 'xs' },
})

function InputGroupButton({
  className,
  type = 'button',
  variant = 'ghost',
  size = 'xs',
  ...props
}: Omit<React.ComponentProps<typeof Button>, 'size'> & VariantProps<typeof inputGroupButtonVariants>) {
  return (
    <Button
      type={type}
      data-size={size}
      variant={variant}
      className={cn(inputGroupButtonVariants({ size }), className)}
      {...props}
    />
  )
}

function InputGroupText({ className, ...props }: React.ComponentProps<'span'>) {
  return (
    <span
      className={cn(
        "flex items-center gap-1.5 type-body text-muted-foreground [&_svg]:pointer-events-none [&_svg:not([class*='size-'])]:size-[13px]",
        className
      )}
      {...props}
    />
  )
}

function InputGroupInput({ className, ...props }: React.ComponentProps<'input'>) {
  return (
    <Input
      data-slot='input-group-control'
      className={cn('h-full flex-1 rounded-none border-0 bg-transparent px-2 shadow-none focus-visible:ring-0 disabled:bg-transparent', className)}
      {...props}
    />
  )
}

function InputGroupTextarea({ className, ...props }: React.ComponentProps<'textarea'>) {
  return (
    <Textarea
      data-slot='input-group-control'
      className={cn('flex-1 resize-none rounded-none border-0 bg-transparent py-2 shadow-none focus-visible:ring-0', className)}
      {...props}
    />
  )
}

export { InputGroup, InputGroupAddon, InputGroupButton, InputGroupText, InputGroupInput, InputGroupTextarea }
