import { setTimeout } from 'node:timers/promises'
import { ApplicationFailure } from '@temporalio/common'
import type { CreateActionInput, OSuite, StudioActionResponse } from 'osuite'
import type { Schedule } from './protocol.js'

// The import and require() builds of the SDK declare different classes. These three methods agree.
export type StudioClient = Pick<OSuite, 'createAction' | 'getApprovalStatus' | 'updateOutcome'>

// Safe to repeat: the action ID never changes, and Studio accepts the same outcome twice.
export function transient(error: unknown) {
  const { code, status = 0 } = (error ?? {}) as { code?: string, status?: number }
  return code === 'OSUITE_REQUEST_TIMEOUT' || code === 'NETWORK' || status === 429 || status >= 500
}

export function stop(type: string, id?: string): never {
  throw ApplicationFailure.nonRetryable(type, type, ...(id ? [id] : []))
}

function timestamp(value: unknown) {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T/.test(value) ? Date.parse(value) : NaN
}

export async function checkApproval(client: StudioClient, id: string) {
  const status = await client.getApprovalStatus(id).catch(error => {
    if (transient(error)) throw ApplicationFailure.retryable('OSuite is unavailable, still waiting', 'ApprovalPending')
    return stop('ApprovalUnavailable', id)
  })
  if (status?.action_id !== id || (status.operation_id != null && status.operation_id !== id)) stop('InvalidApproval', id)
  switch (status.approval?.state) {
    case 'expired': stop('ApprovalExpired', id)
    case 'cancelled':
    case 'denied': stop('ApprovalDenied', id)
    case 'approved':
      // Only a second registration redeems the grant. This check just ends the wait.
      if (status.business?.decision !== 'allow' ||
          !Array.isArray(status.uncertainty) || status.uncertainty.length) stop('InvalidApproval', id)
      return
    case 'pending':
      if (status.execution?.released !== false || status.business?.decision !== 'require_approval' ||
          !Array.isArray(status.uncertainty) || status.uncertainty.some(code => code !== 'APPROVAL_OPEN'))
        stop('InvalidApproval', id)
      throw ApplicationFailure.retryable('Waiting for OSuite approval', 'ApprovalPending')
    default: stop('InvalidApproval', id)
  }
}

export function admit(reply: StudioActionResponse, id: string, phase: Schedule['phase'], request: CreateActionInput) {
  const action = reply?.action
  const decision = reply?.decision?.decision
  const approval = reply?.approval
  if (reply?.error || reply?.authorized === false || reply?.action_id !== id || action?.action_id !== id ||
      (reply.status != null && reply.status !== action.status) ||
      (action.action_type != null && action.action_type !== request.action_type) ||
      (action.tool_input_digest != null && action.tool_input_digest !== request.tool_input_digest) ||
      (approval?.action_id != null && approval.action_id !== id)) stop('InvalidAdmission', id)
  if (decision === 'block' || approval?.state === 'denied') stop('ApprovalDenied', id)
  if (approval?.state === 'expired' || action.status === 'expired') stop('ApprovalExpired', id)
  const review = decision === 'require_approval' || decision === 'require_dual_approval'
  if (review && action.status === 'pending_approval' && approval?.state === 'pending' && phase === 'start')
    stop('OSuiteApprovalRequired', id)
  if (action.status !== 'running' || action.timestamp_end != null) stop('InvalidAdmission', id)
  if (phase === 'start' && (decision === 'allow' || decision === 'warn') && approval === undefined &&
      action.approved_at == null && action.approved_by == null &&
      action.approval_decision == null && action.approval_redeemed_at == null) return
  // Studio sets every one of these times, so Worker clock skew cannot reject a valid grant.
  const redeemed = timestamp(action.approval_redeemed_at)
  const expires = timestamp(action.approval_expires_at)
  if (review && approval?.state === 'approved' && approval.reused === true &&
      action.approval_decision === 'allow' && typeof action.approved_by === 'string' && action.approved_by.trim() &&
      timestamp(action.approved_at) <= redeemed && redeemed < expires &&
      (approval.expires_at === undefined || timestamp(approval.expires_at) === expires) &&
      (approval.decided_by === undefined || approval.decided_by === action.approved_by) &&
      (approval.decided_at === undefined || timestamp(approval.decided_at) === timestamp(action.approved_at))) return
  stop('InvalidAdmission', id)
}

export async function record(client: StudioClient, id: string, status: 'completed' | 'failed') {
  let reply
  for (let attempt = 1; !reply; attempt++) {
    try { reply = await client.updateOutcome(id, { status }) } catch (error) {
      if (attempt === 3 || !transient(error)) stop('OutcomeUnconfirmed', id)
      await setTimeout(attempt * 500)
    }
  }
  if (reply?.action?.action_id !== id || reply.action.status !== status ||
      (reply.action_id != null && reply.action_id !== id)) stop('OutcomeUnconfirmed', id)
}
