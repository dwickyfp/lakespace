import { shortcutLabel } from '@/lib/shortcut'
import { SearchIcon } from 'lucide-react'
import { cn } from '@/lib/utils'
import { useSearch } from '@/context/search-provider'
import { Kbd } from '@/components/ui/kbd'

/** SPEC "Search field": 220 x 26, opens the command menu (⌘K). */
export function Search({
  className = '',
  placeholder = 'Search',
  ...props
}: React.ComponentProps<'button'> & { placeholder?: string }) {
  const { setOpen } = useSearch()
  return (
    <button
      type='button'
      {...props}
      className={cn(
        'flex h-[26px] w-[220px] min-w-0 shrink items-center gap-1.5 rounded-(--radius-nav) border border-shell bg-surface ps-2 pe-[5px] text-start transition-colors hover:bg-subtle focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2 focus-visible:ring-offset-background focus-visible:outline-none',
        className
      )}
      aria-keyshortcuts='Meta+K Control+K'
      onClick={() => setOpen(true)}
    >
      <SearchIcon aria-hidden='true' className='size-[13px] shrink-0 text-muted-foreground' />
      <span className='min-w-0 flex-1 truncate type-body text-muted-foreground'>{placeholder}</span>
      <Kbd className='hidden sm:inline-flex'>{shortcutLabel('⌘K')}</Kbd>
    </button>
  )
}
