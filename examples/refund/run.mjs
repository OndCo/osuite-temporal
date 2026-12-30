import { fileURLToPath } from 'node:url'
import { Client } from '@temporalio/client'
import { Worker, Runtime, DefaultLogger } from '@temporalio/worker'
import { OSuitePlugin } from 'osuite-temporal'
import { temporal, serve, studio, issue } from './local.mjs'

Runtime.install({ logger: new DefaultLogger('ERROR') })
const env = await temporal()
const local = await serve()
const client = studio(local.baseUrl)
const plugin = new OSuitePlugin({
  client,
  activities: {
    issueRefund: {
      action: ([order, cents]) => ({
        action_type: 'refund.create', declared_goal: 'Refund a returned item', input_summary: { order, cents },
      }),
    },
  },
  approval: { pollInterval: '1s', timeout: '20s' },
})
const plugins = [plugin]
const taskQueue = 'refund-example'
try {
  const temporalClient = new Client({ connection: env.connection, plugins })
  const worker = await Worker.create({
    connection: env.nativeConnection, taskQueue, plugins,
    workflowsPath: fileURLToPath(new URL('./workflows.js', import.meta.url)),
    activities: { issueRefund: (order, cents) => issue(local.baseUrl, order, cents) },
  })
  await worker.runUntil(async () => {
    const handle = await temporalClient.workflow.start('refund', {
      workflowId: 'return-42', taskQueue, args: ['order-42', 1200], workflowExecutionTimeout: '30s',
    })
    for (let i = 0; i < 200 && !local.requests.some(r => r.method === 'GET'); i++) await env.sleep(50)
    const [id] = local.actions.keys()
    if (!local.requests.some(r => r.method === 'GET') || !id || local.payments.length) throw Error('Expected a pending review')
    console.log('Waiting for OSuite approval · issueRefund ·', id)
    console.log('Local reviewer approves. Payment requests so far:', local.payments.length)
    await client.approveAction(id, 'allow')
    const result = await handle.result()
    const { status } = local.actions.get(id).action
    if (local.payments.length !== 1 || status !== 'completed') throw Error('Expected one completed refund')
    console.log(result, status, 'Payment requests:', local.payments.length)
  })
} finally {
  await local.close()
  await env.teardown()
}
