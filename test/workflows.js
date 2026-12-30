import { proxyActivities, proxyLocalActivities, continueAsNew } from '@temporalio/workflow'

export async function exercise(order, mode = 'normal') {
  const short = ['crash', 'timeout', 'last'].includes(mode)
  const options = {
    startToCloseTimeout: short ? '1s' : '6s', heartbeatTimeout: '500ms',
    retry: { initialInterval: '100ms', maximumAttempts: mode === 'last' ? 1 : 5 },
  }
  const api = proxyActivities(options)
  if (mode === 'plain') return api.lookup(order)
  if (mode === 'local' || mode === 'plain-local') {
    const local = proxyLocalActivities({ startToCloseTimeout: '2s' })
    return mode === 'local' ? local.issueRefund(order) : local.lookup(order)
  }
  if (mode === 'pair') return Promise.all([api.issueRefund(order), api.issueRefund(order)])
  if (mode === 'no-reader') return api.blindRefund(order)
  const result = await api.issueRefund(order)
  if (mode === 'continue') return continueAsNew(order, 'normal')
  return result
}
