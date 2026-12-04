// All on and All off (api_v2.md §6 "Bulk operations"). The answers are the
// run as it stands; how it goes comes on the stream.
import { queryOptions } from '@tanstack/react-query'
import type { BulkOperation, CurrentOperation, OperationPlan } from '@/api/schema'
import { getJson, sendJson } from '@/api/client'
import type { OperationKind } from '@/domain/operations'

/** What a start would do now. Never kept: the floor moves. */
export function previewQuery(kind: OperationKind) {
  return queryOptions({
    queryKey: ['operations', 'preview', kind],
    queryFn: () => getJson<OperationPlan>(`/api/v2/operations/preview?kind=${kind}`),
    staleTime: 0,
    gcTime: 0,
  })
}

/** Starts a museum-wide run. Throws an ApiError when refused. */
export async function startOperation(kind: OperationKind): Promise<BulkOperation | null> {
  const response = await sendJson('POST', '/api/v2/operations', { kind })
  return ((await response.json()) as CurrentOperation).operation
}

/** Asks a run to stop; it does so between games. */
export async function stopOperation(operationId: string): Promise<BulkOperation | null> {
  const response = await sendJson('POST', `/api/v2/operations/${encodeURIComponent(operationId)}/cancel`)
  return ((await response.json()) as CurrentOperation).operation
}
