import {
  ActivityFailure, ApplicationFailure, TimeoutFailure, defaultPayloadConverter,
  isCancellation, scheduleActivity, workflowInfo,
  type ActivityOptions, type WorkflowInterceptors,
} from '@temporalio/workflow'
import { header, poll, type BundleConfig, type Schedule } from './protocol.js'

// Temporal bundles interceptor modules with Webpack. Only names and durations cross this boundary.
declare const __resourceQuery: string
const config: BundleConfig = JSON.parse(decodeURIComponent(__resourceQuery.slice(1)))
const managed = new Set(config.names)
const continuation = Symbol('osuite')
type Options = ActivityOptions & { [continuation]?: Schedule }

async function wait(id: string, name: string, taskQueue?: string) {
  try {
    await scheduleActivity(poll, [id], {
      taskQueue, summary: `Waiting for OSuite approval · ${name} · ${id}`,
      heartbeatTimeout: '5s', startToCloseTimeout: '35s',
      scheduleToCloseTimeout: config.timeout,
      retry: { initialInterval: config.interval, maximumInterval: config.interval, backoffCoefficient: 1 },
    })
  } catch (error) {
    // Temporal may surface the last retryable failure when the next retry would miss the deadline.
    if (error instanceof ActivityFailure && (error.cause instanceof TimeoutFailure ||
        (error.cause instanceof ApplicationFailure && error.cause.type === 'ApprovalPending')))
      throw ApplicationFailure.nonRetryable('OSuite approval timed out', 'ApprovalTimeout', id)
    throw error
  }
}

export function interceptors(): WorkflowInterceptors {
  // Count logical calls only. Polls and approval timing must never shift later identities.
  let position = 0
  return { outbound: [{
    scheduleLocalActivity(input, next) {
      if (managed.has(input.activityType))
        throw ApplicationFailure.nonRetryable('Use a remote Activity for OSuite', 'ManagedLocalActivity')
      return next(input)
    },
    scheduleActivity(input, next) {
      const { activityType, args, typeInfo } = input
      if (!managed.has(activityType)) return next(input)
      const options: Options = input.options
      const call = options[continuation] ?? {
        originalRun: workflowInfo().originalExecutionRunId, position: ++position, phase: 'start',
      }
      // Obtain a fresh SDK sequence and cancellation handler for each new command.
      const resume = (phase: Schedule['phase'], approvalId?: string) => {
        const resumed: Options = { ...options, [continuation]: { ...call, phase, approvalId } }
        if (phase === 'recover') {
          resumed.retry = { maximumAttempts: 1 }
          resumed.startToCloseTimeout = resumed.scheduleToCloseTimeout = '35s'
        }
        return scheduleActivity(activityType, args, resumed, typeInfo)
      }
      return next({
        ...input, options: { ...options, heartbeatTimeout: options.heartbeatTimeout ?? '10s' },
        headers: { ...input.headers, [header]: defaultPayloadConverter.toPayload(call) },
      }).catch(async (error: unknown) => {
        if (isCancellation(error) || !(error instanceof ActivityFailure)) throw error
        const cause = error.cause
        if (cause instanceof TimeoutFailure) {
          if (call.phase !== 'recover') return resume('recover')
          throw ApplicationFailure.nonRetryable('OSuite read-back timed out', 'OutcomeUnknown')
        }
        if (call.phase !== 'start' || !(cause instanceof ApplicationFailure) ||
            cause.type !== 'OSuiteApprovalRequired') throw error
        const id = cause.details?.[0]
        if (typeof id !== 'string' || !/^ot_[a-f0-9]{64}$/.test(id)) throw error
        await wait(id, activityType, options.taskQueue)
        return resume('claim', id)
      })
    },
  }] }
}
