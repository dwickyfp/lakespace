import { z } from 'zod'
import { createFileRoute } from '@tanstack/react-router'
import { WorkspacesPage } from '@/features/workspaces'

const searchSchema = z.object({
  file: z.string().optional(),
  q: z.string().optional(),
  template: z.string().optional(),
  /** File name for a worksheet opened from `q` without `file`. */
  title: z.string().optional(),
  /** Home's Create menu: start a new, empty SQL file or notebook in My workspace. */
  new: z.enum(['sql', 'notebook']).optional(),
})

export const Route = createFileRoute('/_authenticated/workspaces/')({
  validateSearch: searchSchema,
  component: WorkspacesPage,
})
