import { createHash } from 'node:crypto'
import { join } from 'node:path'
import { Context } from '@temporalio/activity'
import {
  ApplicationFailure, CancelledFailure, defaultPayloadConverter, type Duration,
} from '@temporalio/common'
import { msToNumber } from '@temporalio/common/lib/time'
import { SimplePlugin } from '@temporalio/plugin'
import type { ActivityInterceptorsFactory, WorkerOptions } from '@temporalio/worker'
import type { CreateActionInput, OSuiteError } from 'osuite'
import { header, poll, type BundleConfig, type Schedule } from './protocol.js'
import { admit, checkApproval, record, stop, transient, type StudioClient } from './studio.js'

export type Observation = { state: 'applied', result: unknown } | { state: 'not_applied' | 'unknown' }

export interface ActivityRule {
  action(args: readonly unknown[]): Required<Pick<CreateActionInput, 'action_type' | 'declared_goal' | 'input_summary'>>
  isDefiniteFailure?(error: unknown): boolean
  readBack?(args: readonly unknown[], context: { operationId: string }): Promise<Observation>
}

export interface OSuitePluginOptions {
  client: StudioClient
  activities: Record<string, ActivityRule>
  approval?: { pollInterval?: Duration, timeout?: Duration }
}

function digest(value: unknown) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex')
}

async function withHeartbeat<T>(ctx: Context, work: () => Promise<T>): Promise<T> {
  const ms = ctx.info.heartbeatTimeoutMs
  const beat = () => ctx.heartbeat()
  const timer = ms && !ctx.info.isLocal ? setInterval(beat, Math.min(1000, ms / 3)).unref() : undefined
  try {
    if (timer) beat()
    ctx.cancellationSignal.throwIfAborted()
    return await work()
  } catch (error) {
    if (ctx.cancellationSignal.aborted || error instanceof CancelledFailure)
      throw new CancelledFailure('Activity cancelled')
    throw error
  } finally {
    clearInterval(timer)
  }
}

async function govern(ctx: Context, client: StudioClient, rule: ActivityRule, args: unknown[],
                      call: Schedule, execute: () => Promise<unknown>) {
  const { namespace, workflowExecution, startToCloseTimeoutMs } = ctx.info
  const started = performance.now()
  const id = 'ot_' + digest([namespace, workflowExecution!.workflowId, call.originalRun, call.position])
  const signal = ctx.cancellationSignal

  async function recover() {
    signal.throwIfAborted()
    let observation
    try { observation = await rule.readBack?.(args, { operationId: id }) } catch { /* inconclusive */ }
    signal.throwIfAborted()
    // An empty read cannot fence a delayed request.
    if (observation?.state !== 'applied' || !Object.hasOwn(observation, 'result')) stop('OutcomeUnknown', id)
    await record(client, id, 'completed')
    return observation.result
  }

  if (call.phase === 'claim' && call.approvalId !== id) stop('InvalidSchedule', id)
  if (call.phase === 'recover') return recover()
  let request: CreateActionInput
  try {
    const { action_type, declared_goal, input_summary } = rule.action(args)
    if (typeof action_type !== 'string' || !action_type.trim() ||
        typeof declared_goal !== 'string' || !declared_goal.trim() || input_summary == null) throw new TypeError()
    // The SDK adds the agent. Its CommonJS client exposes methods only, so agentId cannot be read here.
    request = { action_type, declared_goal, input_summary, action_id: id, tool_input_digest: digest([id, args]) }
  } catch { stop('InvalidAction', id) }

  let reply
  try { reply = await client.createAction(request) } catch (error) {
    // Studio keeps the ID, so the Activity retry policy can ride out an outage.
    if (transient(error)) throw ApplicationFailure.retryable('OSuite registration unavailable', 'RegistrationUnavailable', id)
    const failure = error as OSuiteError
    if (failure?.name === 'GuardBlockedError') stop('ApprovalDenied', id)
    if (failure?.status === 409) {
      // Other conflicts (e.g. a binding mismatch) are not evidence of a previous dispatch.
      if (failure.message !== 'Action with this action_id already exists') stop('RegistrationConflict', id)
      if (call.phase === 'claim') {
        const status = await client.getApprovalStatus(id).catch(() => undefined)
        if (status?.action_id === id && status.approval?.state === 'expired') stop('ApprovalExpired', id)
      }
      return recover()
    }
    stop('RegistrationFailed', id)
  }
  signal.throwIfAborted()
  admit(reply, id, call.phase, request)
  if (performance.now() - started >= startToCloseTimeoutMs) stop('AdmissionTimedOut', id)
  let result
  try { result = await execute() } catch (error) {
    if (signal.aborted || error instanceof CancelledFailure) throw new CancelledFailure('Activity cancelled')
    let definite = false
    try { definite = rule.isDefiniteFailure?.(error) === true } catch { /* inconclusive */ }
    if (!definite) return recover()
    await record(client, id, 'failed')
    // Workflows may branch on the type their own Activity throws.
    if (error instanceof ApplicationFailure && error.type)
      throw ApplicationFailure.nonRetryable(error.message, error.type, ...(error.details ?? []))
    stop('DefiniteFailure', id)
  }
  await record(client, id, 'completed')
  return result
}

function intercept(client: StudioClient, rules: Map<string, ActivityRule>): ActivityInterceptorsFactory {
  return ctx => ({ inbound: {
    async execute(input, next) {
      const rule = rules.get(ctx.info.activityType)
      const payload = input.headers[header]
      if (!rule) {
        if (payload) stop('MissingActivityRule')
        return next(input)
      }
      if (ctx.info.isLocal) stop('ManagedLocalActivity')
      if (!payload || !ctx.info.workflowExecution)
        throw ApplicationFailure.nonRetryable('Include OSuitePlugin when bundling Workflows', 'MissingWorkflowInterceptor')
      let call: Schedule
      try { call = defaultPayloadConverter.fromPayload(payload) } catch { stop('InvalidSchedule') }
      if (typeof call?.originalRun !== 'string' || !call.originalRun ||
          !Number.isSafeInteger(call.position) || call.position < 1 ||
          !['start', 'claim', 'recover'].includes(call.phase)) stop('InvalidSchedule')
      return withHeartbeat(ctx, () => govern(ctx, client, rule, input.args, call, () => next(input)))
    },
  } })
}

export class OSuitePlugin extends SimplePlugin {
  constructor({ client, activities, approval }: OSuitePluginOptions) {
    const rules = new Map(Object.entries(activities))
    for (const [name, rule] of rules)
      if (!name || name === poll || typeof rule?.action !== 'function') throw new TypeError('Invalid OSuite Activity rule')
    const config: BundleConfig = {
      names: [...rules.keys()].sort(),
      interval: msToNumber(approval?.pollInterval ?? '15s'),
      timeout: msToNumber(approval?.timeout ?? '1h'),
    }
    for (const ms of [config.interval, config.timeout])
      if (!Number.isSafeInteger(ms) || ms <= 0) throw new RangeError('Invalid approval duration')
    const query = encodeURIComponent(JSON.stringify(config)).replaceAll('!', '%21')
    const module = join(__dirname, 'workflow.js')
    super({
      name: 'osuite.OSuitePlugin', version: '0.1.0',
      activities: { [poll]: (id: string) => withHeartbeat(Context.current(), () => checkApproval(client, id)) },
      workerInterceptors: {
        workflowModules: [module + '?' + query],
        activity: [intercept(client, rules)],
      },
    })
  }

  override configureWorker(options: WorkerOptions) {
    if (options.activities && poll in options.activities) throw new TypeError(`Reserved Activity: ${poll}`)
    return super.configureWorker(options)
  }
}
