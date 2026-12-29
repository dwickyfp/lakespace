import { Link } from '@tanstack/react-router'
import { House, Sparkles } from 'lucide-react'
import { cn } from '@/lib/utils'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'

export type Surface = 'home' | 'studio'

/**
 * The types name the transition in styles/index.css: the thumb slides, the
 * page fades and moves the same way. A browser without typed view transitions
 * fades the page, one without view transitions changes at once.
 */
const SEGMENTS = [
  { id: 'home', label: 'Home', to: '/', icon: House, transition: { types: ['surface-to-home'] } },
  { id: 'studio', label: 'Studio', to: '/studio', icon: Sparkles, transition: { types: ['surface-to-studio'] } },
] as const

/**
 * Home | Studio, at the same place in the LakeSpace and the LakeStudio
 * sidebar. The thumb marks the app you are in, so it stays on Home on every
 * LakeSpace page. In the icon rail the two icons stand above each other.
 */
export function SurfaceSwitch({
  surface,
  isPage = false,
  collapsed = false,
  className,
}: {
  surface: Surface
  /** The current page is the segment's own page, not another page of the app. */
  isPage?: boolean
  collapsed?: boolean
  className?: string
}) {
  return (
    <div
      role='group'
      aria-label='LakeSpace or LakeStudio'
      data-slot='surface-switch'
      className={cn('shrink-0 rounded-lg bg-emphasis p-0.5', collapsed ? 'w-9 pointer-coarse:w-12' : 'w-full', className)}
    >
      <div className={cn('relative grid', collapsed ? 'grid-rows-2' : 'grid-cols-2')}>
        {/* First, so the labels are drawn over it, also while it slides. */}
        <span
          aria-hidden='true'
          data-slot='surface-switch-thumb'
          className={cn(
            'absolute rounded-md border border-shell bg-surface shadow-(--shadow-surface)',
            collapsed ? 'inset-x-0 h-1/2' : 'inset-y-0 w-1/2',
            collapsed ? (surface === 'home' ? 'top-0' : 'top-1/2') : surface === 'home' ? 'start-0' : 'start-1/2'
          )}
        />
        {SEGMENTS.map((segment) => {
          const active = segment.id === surface
          const link = (
            <Link
              key={segment.id}
              to={segment.to}
              activeOptions={{ exact: true, includeSearch: false }}
              viewTransition={active ? undefined : { types: [...segment.transition.types] }}
              aria-current={active ? (isPage ? 'page' : 'true') : undefined}
              aria-label={collapsed ? segment.label : undefined}
              data-surface={segment.id}
              data-active={active}
              className={cn(
                'relative flex h-8 min-w-0 items-center justify-center gap-2 rounded-md px-2 type-body text-ink-secondary transition-colors hover:text-foreground pointer-coarse:h-11 [&>svg]:size-4 [&>svg]:shrink-0',
                'data-[active=true]:type-body-medium data-[active=true]:text-foreground data-[active=true]:[&>svg]:text-lake',
                'focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none'
              )}
            >
              <segment.icon aria-hidden='true' />
              {collapsed ? null : <span className='truncate'>{segment.label}</span>}
            </Link>
          )
          if (!collapsed) return link
          return (
            <Tooltip key={segment.id}>
              <TooltipTrigger asChild>{link}</TooltipTrigger>
              <TooltipContent side='right' sideOffset={9}>{segment.label}</TooltipContent>
            </Tooltip>
          )
        })}
      </div>
    </div>
  )
}
