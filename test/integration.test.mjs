import { test, before, after } from 'node:test'
import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { createRequire } from 'node:module'
import { once } from 'node:events'
import { resolve } from 'node:path'
import { randomUUID } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'
import { Client } from '@temporalio/client'
import { defaultPayloadConverter, ApplicationFailure, CancelledFailure } from '@temporalio/common'
import { Worker, Runtime, DefaultLogger, bundleWorkflowCode } from '@temporalio/worker'
import { serve, temporal, key } from '../examples/refund/local.mjs'
import { setup, secret } from './worker.mjs'

const workflowsPath = resolve('test/workflows.js')
const taskQueue = 'refund-tests'
const logger = new DefaultLogger('ERROR')
Runtime.install({ logger })
let env, local, fixture, plugins, client, bundle
const workers = []
const orderOf = body => JSON.parse(body.input_summary).order
const creates = order => local.requests.filter(r => r.path === '/api/actions' && orderOf(r.body) === order)
const paid = order => local.payments.filter(p => p.order === order)
const count = (order, n) => assert.equal(paid(order).length, n, 'payment POSTs for ' + order)
const patches = id => local.requests.filter(r => r.path === '/api/actions/' + id && r.method === 'PATCH')
const idOf = order => creates(order)[0].body.action_id
const polls = id => local.requests.filter(r => r.path === '/api/actions/' + id + '/approval-status')
const schedules = history => history.events.filter(e => e.activityTaskScheduledEventAttributes)
const totals = () => [local.requests.length, local.payments.length, local.reads.length]

function policy(body) {
  const order = orderOf(body)
  if (order === 'warn') return 'warn'
  if (order === 'block') return 'block'
  if (order === 'dual') return 'require_dual_approval'
  return order.startsWith('review') || order === 'race' ? 'require_approval' : 'allow'
}

async function fault({ method, body, path }, commit) {
  if (path === '/api/actions') {
    const order = orderOf(body)
    if (order === 'down') return [401, { error: secret }]
    if (order === 'forbidden') return [403, { error: secret }]
    if (order === 'review-blip' && creates(order).length === 1) return [503, { error: secret }]
    if (order === 'conflict') return [409, { code: 'BINDING_MISMATCH' }]
    if (order === 'bad') return [201, { action_id: body.action_id, decision: { decision: 'allow' } }]
    if (order === 'wrong-id') {
      const response = commit()
      response[1].action_id = 'different'
      return response
    }
    if (order === 'wrong-inner') {
      const response = commit()
      response[1].action = { ...response[1].action, action_id: 'different' }
      return response
    }
    if (order === 'review-expire-claim' && creates(order).length === 2)
      local.actions.get(body.action_id).action.approval_expires_at = new Date(0).toISOString()
    if (order === 'review-forged' && creates(order).length === 2) {
      const response = commit()
      delete response[1].approval.reused
      return response
    }
    if (['retry', 'accepted-timeout'].includes(order) && creates(order).length === 1) {
      const response = order === 'retry' ? [503, {}] : commit()
      await sleep(900)
      return response
    }
  } else if (method === 'GET') {
    const action = local.actions.get(path.split('/')[3])?.action
    if (action && orderOf(action) === 'review-blip' && polls(action.action_id).length === 1) return [502, { error: secret }]
    if (action && orderOf(action) === 'review-missing') return [404, { error: secret }]
    if (action && orderOf(action) === 'review-malformed') return [200, { action_id: action.action_id, approval: { state: 'approved' } }]
  } else if (method === 'PATCH') {
    const action = local.actions.get(path.split('/')[3]).action
    if (orderOf(action) === 'patch-error') return [500, { error: secret }]
    if (orderOf(action) === 'review-blip' && patches(action.action_id).length === 1) return [503, { error: secret }]
  }
}

async function runWorker(queue, workflowBundle = bundle, interceptors) {
  const worker = await Worker.create({
    connection: env.nativeConnection, workflowBundle, taskQueue: queue,
    plugins, interceptors, activities: fixture.activities, maxCachedWorkflows: 0,
    maxConcurrentActivityTaskExecutions: 1, identity: 'replacement-' + queue,
  })
  workers.push([worker, worker.run()])
}

before(async () => {
  env = await temporal()
  local = await serve(policy, fault)
  fixture = setup(local.baseUrl)
  plugins = [fixture.plugin]
  client = new Client({ connection: env.connection, plugins })
  bundle = await bundleWorkflowCode({ workflowsPath, plugins, logger })
  await runWorker(taskQueue)
})

after(async () => {
  for (const [worker] of workers) worker.shutdown()
  await Promise.all(workers.map(([, running]) => running))
  await env?.teardown()
  await local?.close()
})

function start(order, mode = 'normal', queue = taskQueue, workflowId = randomUUID()) {
  return client.workflow.start('exercise', {
    workflowId, taskQueue: queue, args: [order, mode], workflowExecutionTimeout: '30s',
  })
}

async function until(predicate, ms = 6000) {
  const end = Date.now() + ms
  while (!predicate()) {
    assert.ok(Date.now() < end, 'Timed out waiting for ' + predicate)
    await sleep(25)
  }
}

async function failed(handle, type) {
  await assert.rejects(handle.result(), error => {
    let cause = error
    while (cause.cause) cause = cause.cause
    if (type === 'Cancelled') return cause instanceof CancelledFailure
    assert.equal(cause.type, type, String(cause))
    assert.equal(cause.nonRetryable, true)
    return true
  })
}

function checkPrivacy(history) {
  const json = JSON.stringify(history)
  for (const value of [secret, key]) {
    assert.ok(!json.includes(value))
    assert.ok(!bundle.code.includes(value))
  }
  function inspect(value) {
    if (value instanceof Uint8Array) {
      for (const forbidden of [key, secret]) assert.ok(!Buffer.from(value).includes(forbidden))
    } else if (value && typeof value === 'object') Object.values(value).forEach(inspect)
  }
  inspect(history)
}

test('bypass: unlisted remote and local calls leave Studio untouched', async () => {
  assert.equal(fixture.plugin.name, 'osuite.OSuitePlugin')
  const before = totals()
  for (const mode of ['plain', 'plain-local']) assert.equal(await (await start('free', mode)).result(), 'found-free')
  assert.deepEqual(totals(), before)
})

test('identity: parallel schedules, continue-as-new and reused Workflow ID', async () => {
  const workflowId = '支付/🧾 ' + 'x'.repeat(150)
  const first = await start('identity', 'pair', taskQueue, workflowId)
  const results = await first.result()
  assert.equal(results.length, 2)
  assert.equal(schedules(await first.fetchHistory()).length, 2)
  await (await start('identity', 'continue', taskQueue, workflowId)).result()
  const ids = creates('identity').map(r => r.body.action_id)
  assert.equal(ids.length, 4)
  assert.equal(new Set(ids).size, 4)
  count('identity', 4)
  for (const id of ids) {
    assert.match(id, /^[A-Za-z0-9_-]{1,100}$/)
    assert.equal(local.actions.get(id).action.status, 'completed')
    assert.equal(patches(id).length, 1)
  }
})

test('reset: rewinding before the call reuses its original identity', async () => {
  const handle = await start('reset')
  const result = await handle.result()
  const history = await handle.fetchHistory()
  const { runId } = await env.connection.workflowService.resetWorkflowExecution({
    namespace: 'default', requestId: randomUUID(), reason: 'test rewind',
    workflowExecution: { workflowId: handle.workflowId, runId: handle.firstExecutionRunId },
    workflowTaskFinishEventId: history.events.find(e => e.workflowTaskCompletedEventAttributes).eventId,
  })
  assert.notEqual(runId, handle.firstExecutionRunId)
  assert.deepEqual(await client.workflow.getHandle(handle.workflowId, runId).result(), result)
  assert.equal(creates('reset').length, 2)
  assert.equal(creates('reset')[1].body.action_id, idOf('reset'))
  count('reset', 1)
})

test('approval: durable polling, Summary, redemption, replay and privacy', async () => {
  const handle = await start('review-ok')
  await until(() => creates('review-ok').length && polls(idOf('review-ok')).length >= 3)
  const id = idOf('review-ok')
  count('review-ok', 0)
  // There is just one Activity slot. Another call fits between polls.
  assert.equal(await (await start('during', 'plain')).result(), 'found-during')
  await fixture.client.approveAction(id, 'allow')
  assert.deepEqual(await handle.result(), paid('review-ok')[0].result)
  count('review-ok', 1)
  assert.ok(local.actions.get(id).action.approval_redeemed_at)
  assert.equal(local.actions.get(id).action.status, 'completed')
  assert.equal(creates('review-ok').length, 2)
  assert.deepEqual(creates('review-ok')[0].body, creates('review-ok')[1].body)
  const history = await handle.fetchHistory()
  const events = schedules(history)
  assert.deepEqual(events.map(e => e.activityTaskScheduledEventAttributes.activityType.name),
    ['issueRefund', 'osuiteWaitForApproval', 'issueRefund'])
  const summary = defaultPayloadConverter.fromPayload(events[1].userMetadata.summary)
  assert.ok(summary.includes(id) && summary.includes('issueRefund') && summary.includes('OSuite'))
  assert.ok(!summary.includes('review-ok'))
  const pollInput = events[1].activityTaskScheduledEventAttributes.input.payloads
  assert.deepEqual(pollInput.map(p => defaultPayloadConverter.fromPayload(p)), [id])
  for (const event of events.filter(e => e !== events[1])) {
    const headers = event.activityTaskScheduledEventAttributes.header.fields
    assert.ok(!JSON.stringify(defaultPayloadConverter.fromPayload(headers['osuite-temporal-v1'])).includes('review-ok'))
  }
  assert.equal(history.events.filter(e => e.timerStartedEventAttributes).length, 0)
  checkPrivacy(history)
  const before = totals()
  await Worker.runReplayHistory({ workflowBundle: bundle, plugins }, history, handle.workflowId)
  assert.deepEqual(totals(), before)
})

test('dual approval: only a redeemed reply can dispatch', async () => {
  const handle = await start('dual')
  await until(() => creates('dual').length && polls(idOf('dual')).length)
  const id = idOf('dual')
  await fixture.client.approveAction(id, 'allow')
  const previous = polls(id).length
  await until(() => polls(id).length > previous)
  count('dual', 0)
  await fixture.client.approveAction(id, 'allow')
  await handle.result()
  count('dual', 1)
})

for (const [order, type] of [
  ['block', 'ApprovalDenied'], ['review-deny', 'ApprovalDenied'], ['review-expire', 'ApprovalExpired'],
  ['review-forged', 'InvalidAdmission'], ['review-expire-claim', 'ApprovalExpired'], ['review-timeout', 'ApprovalTimeout'],
  ['review-missing', 'ApprovalUnavailable'], ['review-malformed', 'InvalidApproval'],
  ['down', 'RegistrationFailed'], ['forbidden', 'RegistrationFailed'], ['bad', 'InvalidAdmission'], ['wrong-id', 'InvalidAdmission'],
  ['wrong-inner', 'InvalidAdmission'], ['conflict', 'RegistrationConflict'], ['definite', 'DefiniteFailure'],
  ['definite-typed', 'CardDeclined'],
]) {
  test('closed: ' + order + ' -> ' + type, async () => {
    const handle = await start(order)
    if (['review-deny', 'review-expire', 'review-forged', 'review-expire-claim'].includes(order)) {
      await until(() => creates(order).length && polls(idOf(order)).length)
      const id = idOf(order)
      if (order === 'review-expire') local.actions.get(id).action.approval_expires_at = new Date(0).toISOString()
      else await fixture.client.approveAction(id, order === 'review-deny' ? 'deny' : 'allow')
    }
    await failed(handle, type)
    count(order, 0)
    const definite = order.startsWith('definite')
    assert.equal(patches(idOf(order)).length, definite ? 1 : 0)
    if (definite) assert.equal(local.actions.get(idOf(order)).action.status, 'failed')
    checkPrivacy(await handle.fetchHistory())
  })
}

test('outage: Studio drops one registration, one status check and one outcome update', async () => {
  const handle = await start('review-blip')
  await until(() => creates('review-blip').length === 2 && polls(idOf('review-blip')).length >= 2)
  const id = idOf('review-blip')
  await fixture.client.approveAction(id, 'allow')
  assert.deepEqual(await handle.result(), paid('review-blip')[0].result)
  count('review-blip', 1)
  assert.equal(patches(id).length, 2)
  assert.equal(local.actions.get(id).action.status, 'completed')
})

test('commonjs: require() loads the plugin and the promise-backed OSuite client', async () => {
  const require = createRequire(import.meta.url)
  const { OSuite } = require('osuite')
  const plugin = new (require('osuite-temporal').OSuitePlugin)({
    client: new OSuite({ baseUrl: local.baseUrl, apiKey: key, agentId: 'refund-worker' }),
    activities: { issueRefund: { action: ([order]) => ({ action_type: 'refund.create', declared_goal: 'Refund', input_summary: { order } }) } },
    approval: { pollInterval: '200ms', timeout: '6s' },
  })
  const worker = await Worker.create({ connection: env.nativeConnection, taskQueue: 'commonjs', workflowsPath,
    plugins: [plugin], activities: fixture.activities, maxCachedWorkflows: 0 })
  workers.push([worker, worker.run()])
  const handle = await start('review-cjs', 'normal', 'commonjs')
  await until(() => creates('review-cjs').length && polls(idOf('review-cjs')).length)
  await fixture.client.approveAction(idOf('review-cjs'), 'allow')
  assert.deepEqual(await handle.result(), paid('review-cjs')[0].result)
  count('review-cjs', 1)
})

test('registration timeout: retry before and after Studio committed', async () => {
  for (const order of ['retry', 'accepted-timeout']) {
    const handle = await start(order)
    if (order === 'retry') await handle.result()
    else await failed(handle, 'OutcomeUnknown')
    assert.equal(creates(order).length, 2)
    assert.deepEqual(creates(order)[0].body, creates(order)[1].body)
    count(order, order === 'retry' ? 1 : 0)
  }
})

for (const [order, mode, type] of [
  ['warn'], ['lost'], ['timeout', 'timeout'], ['last', 'last'], ['unknown', 'normal', 'OutcomeUnknown'],
  ['blind', 'no-reader', 'OutcomeUnknown'], ['late', 'normal', 'OutcomeUnknown'],
  ['reader-error', 'normal', 'OutcomeUnknown'], ['patch-error', 'normal', 'OutcomeUnconfirmed'],
]) {
  test('recovery: ' + order, async () => {
    const handle = await start(order, mode)
    if (type) await failed(handle, type)
    else assert.deepEqual(await handle.result(), paid(order)[0].result)
    count(order, 1)
    const id = idOf(order)
    assert.equal(local.actions.get(id).action.status, type ? 'running' : 'completed')
    assert.equal(patches(id).length, type === 'OutcomeUnknown' ? 0 : order === 'patch-error' ? 3 : 1)
    assert.equal(fixture.attempts.filter(([name]) => name === order).length, 1)
    assert.equal(fixture.observed.includes(id), !['blind', 'patch-error', 'warn'].includes(order))
    if (order === 'timeout') assert.equal(creates(order).length, 2)
    checkPrivacy(await handle.fetchHistory())
  })
}

test('local and missing interceptor: both entry points fail closed', async () => {
  await runWorker('bare', await bundleWorkflowCode({ workflowsPath, logger }))
  const before = totals()
  await failed(await start('local', 'local'), 'ManagedLocalActivity')
  await failed(await start('bare-local', 'local', 'bare'), 'ManagedLocalActivity')
  await failed(await start('bare', 'normal', 'bare'), 'MissingWorkflowInterceptor')
  assert.deepEqual(totals(), before)
})

test('cancellation: stop polling before the reviewer replies', async () => {
  const handle = await start('review-cancel')
  await until(() => creates('review-cancel').length && polls(idOf('review-cancel')).length)
  await handle.cancel()
  await failed(handle, 'Cancelled')
  const id = idOf('review-cancel')
  await fixture.client.approveAction(id, 'allow')
  await sleep(1200)
  assert.equal(creates('review-cancel').length, 1)
  count('review-cancel', 0)
})

test('heartbeat: long execution survives, cancellation during a write stays unresolved', async () => {
  await (await start('heartbeat')).result()
  count('heartbeat', 1)
  assert.equal(creates('heartbeat').length, 1)
  assert.equal(local.actions.get(idOf('heartbeat')).action.status, 'completed')
  const handle = await start('cancel-running')
  await until(() => paid('cancel-running').length)
  await handle.cancel()
  await failed(handle, 'Cancelled')
  await sleep(1700)
  count('cancel-running', 1)
  assert.equal(patches(idOf('cancel-running')).length, 0)
  assert.equal(local.actions.get(idOf('cancel-running')).action.status, 'running')
})

test('race: two concurrent claims on one grant admit only one payment', async () => {
  // An outer test interceptor forks the real, rescheduled Activity into two simultaneous
  // deliveries. Each passes through the plugin and the SDK's HTTP transport independently.
  let results
  await runWorker('race', bundle, { activity: [ctx => ({ inbound: {
    async execute(input, next) {
      if (ctx.info.activityType !== 'blindRefund' || !creates('race').length) return next(input)
      results = await Promise.allSettled([next(input), next(input)])
      const winner = results.find(r => r.status === 'fulfilled')
      if (!winner) throw ApplicationFailure.nonRetryable('No admission')
      return winner.value
    },
  } })] })
  const handle = await start('race', 'no-reader', 'race')
  await until(() => creates('race').length && polls(idOf('race')).length)
  const id = idOf('race')
  await fixture.client.approveAction(id, 'allow')
  assert.deepEqual(await handle.result(), paid('race')[0].result)
  assert.deepEqual(creates('race').map(r => r.status).sort(), [200, 202, 409])
  assert.equal(new Set(creates('race').map(r => r.body.action_id)).size, 1)
  assert.ok(local.actions.get(id).action.approval_redeemed_at)
  assert.equal(results.filter(r => r.status === 'fulfilled').length, 1)
  const loser = results.find(r => r.status === 'rejected').reason
  assert.equal(loser.type, 'OutcomeUnknown')
  assert.equal(loser.nonRetryable, true)
  count('race', 1)
  await assert.rejects(fixture.client.createAction(creates('race')[0].body), { status: 409 })
})

test('crash: kill a Worker after the payment, recover on a different Worker', async () => {
  const queue = 'process-recovery'
  const child = fork(new URL('./child.mjs', import.meta.url))
  const exited = once(child, 'exit')
  try {
    child.send({ address: env.address, baseUrl: local.baseUrl, taskQueue: queue, workflowsPath })
    const handle = await start('crash', 'crash', queue)
    await until(() => paid('crash').length, 10000)
    child.kill('SIGKILL')
    assert.equal((await exited)[1], 'SIGKILL')
    await runWorker(queue)
    assert.deepEqual(await handle.result(), paid('crash')[0].result)
    count('crash', 1)
    assert.equal(creates('crash').length, 2)
    assert.deepEqual(creates('crash')[0].body, creates('crash')[1].body)
    assert.ok(fixture.observed.includes(idOf('crash')))
    assert.equal(local.actions.get(idOf('crash')).action.status, 'completed')
    const history = await handle.fetchHistory()
    assert.equal(schedules(history).length, 1)
    const event = history.events.find(e => e.activityTaskStartedEventAttributes)
    assert.equal(event.activityTaskStartedEventAttributes.attempt, 2)
    const before = totals()
    await Worker.runReplayHistory({ workflowBundle: bundle, plugins }, history, handle.workflowId)
    assert.deepEqual(totals(), before)
  } finally {
    if (!child.killed) child.kill('SIGKILL')
  }
})
