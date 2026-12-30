import { Context } from '@temporalio/activity'
import { ApplicationFailure } from '@temporalio/common'
import { OSuitePlugin } from 'osuite-temporal'
import { studio, issue } from '../examples/refund/local.mjs'

export const secret = 'sensitive-detail-worker-only'
export function setup(baseUrl, crash = false) {
  const client = studio(baseUrl, 500)
  const observed = []
  function action([order]) {
    return { action_type: 'refund.create', declared_goal: secret, input_summary: { order } }
  }
  const plugin = new OSuitePlugin({
    client,
    activities: {
      blindRefund: { action },
      issueRefund: {
        action,
        isDefiniteFailure: error => error instanceof RangeError || error.type === 'CardDeclined',
        async readBack([order], { operationId }) {
          observed.push(operationId)
          const result = await (await fetch(baseUrl + '/refunds/' + encodeURIComponent(order))).json()
          if (order === 'unknown') return { state: 'unknown' }
          if (order === 'reader-error') throw Error(secret)
          if (!result || order === 'late') return { state: 'not_applied' }
          return { state: 'applied', result }
        },
      },
    },
    approval: { pollInterval: '200ms', timeout: '6s' },
  })
  const attempts = []
  async function issueRefund(order) {
    const ctx = Context.current()
    attempts.push([order, ctx.info.attempt])
    if (order === 'definite') throw RangeError(secret)
    if (order === 'definite-typed') throw ApplicationFailure.create({ type: 'CardDeclined', message: 'Declined' })
    const result = await issue(baseUrl, order, 1200)
    if (crash) await new Promise(() => {})
    // Far past the one second limit: a busy server may enforce a timeout late.
    if (['timeout', 'last'].includes(order)) await ctx.sleep(10_000)
    if (['heartbeat', 'cancel-running'].includes(order)) await ctx.sleep(1600)
    if (['lost', 'reader-error', 'unknown', 'late', 'blind'].includes(order)) throw Error(secret)
    return result
  }
  const activities = { issueRefund, blindRefund: issueRefund, lookup: async order => 'found-' + order }
  return { plugin, client, activities, observed, attempts }
}
