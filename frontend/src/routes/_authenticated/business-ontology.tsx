import { z } from 'zod'
import { createFileRoute } from '@tanstack/react-router'
import { BusinessOntologyPage } from '@/features/ontology'

const searchSchema = z.object({
  tab: z.enum([
    'overview',
    'concepts',
    'derived',
    'checks',
    'proposals',
    'evaluation',
    'releases',
    'domains',
  ]).optional().catch(undefined),
  /** The ontology shown; absent means ``ont_legacy``. */
  ontology: z.string().regex(/^ont_[a-z][a-z0-9_]{0,39}$/).optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/business-ontology')({
  validateSearch: searchSchema,
  component: BusinessOntologyPage,
})
