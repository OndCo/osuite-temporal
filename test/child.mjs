import { Runtime, DefaultLogger, Worker, NativeConnection } from '@temporalio/worker'
import { setup } from './worker.mjs'

Runtime.install({ logger: new DefaultLogger('ERROR') })
process.once('message', async ({ address, baseUrl, taskQueue, workflowsPath }) => {
  const { plugin, activities } = setup(baseUrl, true)
  const connection = await NativeConnection.connect({ address })
  const worker = await Worker.create({
    taskQueue, workflowsPath, connection, maxCachedWorkflows: 0, plugins: [plugin], activities, identity: 'original-worker',
  })
  await worker.run()
})
