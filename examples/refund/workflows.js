import { proxyActivities } from '@temporalio/workflow'

const { issueRefund } = proxyActivities({ startToCloseTimeout: '10s' })

export async function refund(order, cents) {
  return issueRefund(order, cents)
}
