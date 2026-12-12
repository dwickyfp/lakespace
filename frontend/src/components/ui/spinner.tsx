import { Loader2 } from 'lucide-react'
import { cn } from '@/lib/utils'

// shadcn/ui Spinner at the LakeSpace icon size (RULES 6: 14 px in buttons and
// rows). It announces itself as a status; pass a label for what is loading.
function Spinner({ className, 'aria-label': label = 'Loading', ...props }: React.ComponentProps<'svg'>) {
  return (
    <Loader2
      role='status'
      aria-label={label}
      className={cn('size-3.5 shrink-0 animate-spin motion-reduce:animate-none', className)}
      {...props}
    />
  )
}

export { Spinner }
