import { createServer } from 'node:http'
import { TestWorkflowEnvironment } from '@temporalio/testing'
import { OSuite } from 'osuite'

export function temporal() {
  const path = process.env.TEMPORAL_CLI
  const executable = path ? { type: 'existing-path', path } : { type: 'cached-download', version: 'v1.11.0' }
  return TestWorkflowEnvironment.createLocal({
    server: { ip: '127.0.0.1', ui: false, executable },
  })
}

export const key = 'local-only-test-key'
export function studio(baseUrl, requestTimeoutMs = 2000) {
  return new OSuite({ baseUrl, apiKey: key, agentId: 'refund-worker', requestTimeoutMs })
}

// The fake payment API deliberately accepts duplicates. Every POST is counted before replying.
export async function serve(policy = () => 'require_approval', fault = () => {}) {
  const actions = new Map()
  const requests = [], payments = [], reads = []
  const duplicate = [409, { error: 'Action with this action_id already exists' }]
  const missing = [404, { error: 'Action not found' }]

  function review(row) {
    if (['pending', 'approved'].includes(row.state) && !row.action.approval_redeemed_at &&
        Date.parse(row.action.approval_expires_at) <= Date.now()) {
      row.state = row.action.status = 'expired'
    }
    return {
      state: row.state, review_url: baseUrl + '/reviews/' + row.action.action_id,
      expires_at: row.action.approval_expires_at,
    }
  }
  function create(body) {
    const { action_id, agent_id, action_type, declared_goal, input_summary, tool_input_digest } = body
    if (!/^[\w-]{1,100}$/.test(action_id) || !agent_id || !action_type || !declared_goal ||
        typeof input_summary !== 'string') return [400, { error: 'Validation failed' }]
    const decision = { decision: policy(body) }
    const fingerprint = JSON.stringify([agent_id, action_type, declared_goal, input_summary, tool_input_digest, decision])
    const pending = ['require_approval', 'require_dual_approval'].includes(decision.decision)
    if (pending) {
      const existing = [...actions.values()].find(row => row.fingerprint === fingerprint &&
        ['pending', 'approved', 'denied'].includes(review(row).state) && !row.action.approval_redeemed_at)
      if (existing) {
        const { action, state } = existing
        // No await between checking the grant and consuming it.
        if (state === 'approved') action.approval_redeemed_at = new Date().toISOString()
        return [state === 'pending' ? 202 : 200, {
          action_id: action.action_id, action, decision, approval: { ...review(existing), reused: true },
        }]
      }
    }
    if (actions.has(action_id)) return duplicate
    const blocked = decision.decision === 'block'
    const action = { action_id, agent_id, action_type, input_summary,
      status: blocked ? 'blocked' : pending ? 'pending_approval' : 'running' }
    const row = { action, votes: 0, required: decision.decision === 'require_dual_approval' ? 2 : 1,
      state: pending ? 'pending' : 'not_required', fingerprint }
    actions.set(action_id, row)
    if (pending) action.approval_expires_at = new Date(Date.now() + 60_000).toISOString()
    return [blocked ? 403 : pending ? 202 : 201, {
      action_id, action, decision, ...(pending && { approval: review(row) }),
    }]
  }

  function route({ method, path, body }) {
    if (path === '/api/actions' && method === 'POST') return create(body)
    const [, , resource, id, sub] = path.split('/')
    const row = actions.get(id)
    if (!row) return missing
    const { action } = row
    const approval = review(row)
    if (resource === 'approvals' && method === 'POST') {
      if (row.state !== 'pending' || !['allow', 'deny'].includes(body.decision)) return [409, { error: 'Review closed' }]
      if (body.decision === 'allow' && ++row.votes < row.required) return [200, { action }]
      action.approval_decision = body.decision
      row.state = body.decision === 'allow' ? 'approved' : 'denied'
      action.status = row.state === 'approved' ? 'running' : 'failed'
      action.approved_by = 'local-reviewer'
      action.approved_at = new Date().toISOString()
      return [200, { action }]
    }
    if (resource !== 'actions') return missing
    if (method === 'GET' && sub === 'approval-status') {
      // As in Studio, released means the review is over. It says nothing about redemption.
      const released = ['approved', 'denied'].includes(row.state)
      return [200, { action_id: id, approval,
        business: { decision: action.approval_decision ?? 'require_approval' },
        execution: { state: released ? action.status : 'not_started', released,
          outcome_known: !['running', 'pending_approval'].includes(action.status) },
        uncertainty: row.state === 'pending' ? ['APPROVAL_OPEN'] : [],
      }]
    }
    if (method === 'PATCH' && !sub) {
      if ((action.status !== 'running' && action.status !== body.status) ||
          (row.state !== 'not_required' && !action.approval_redeemed_at) ||
          !['completed', 'failed'].includes(body.status) || !body.timestamp_end) return [409, { error: 'Invalid outcome' }]
      Object.assign(action, body)
      return [200, { action }]
    }
    return method === 'GET' && !sub ? [200, { action }] : missing
  }

  const server = createServer(async (req, res) => {
    let data = ''
    for await (const chunk of req) data += chunk
    const { method, url: path } = req
    const body = data && JSON.parse(data)
    function send(status, value) {
      res.writeHead(status, { 'content-type': 'application/json' })
      res.end(JSON.stringify(value))
    }
    if (method === 'POST' && path === '/refunds') {
      const result = { receipt: 'refund-' + (payments.length + 1) }
      payments.push({ ...body, result })
      return send(201, result)
    }
    if (method === 'GET' && path.startsWith('/refunds/')) {
      const order = decodeURIComponent(path.slice(9))
      reads.push(order)
      return send(200, payments.find(p => p.order === order)?.result ?? null)
    }
    if (req.headers['x-api-key'] !== key) return send(401, { error: 'Unauthorized' })
    const request = { method, path, body }
    requests.push(request)
    const reply = await fault(request, () => route(request))
    const result = reply ?? route(request)
    request.status = result[0]
    send(...result)
  })
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve))
  const baseUrl = 'http://127.0.0.1:' + server.address().port
  return { actions, requests, payments, reads, baseUrl, close: () => new Promise(resolve => {
    server.close(resolve)
    server.closeAllConnections()
  }) }
}

export async function issue(baseUrl, order, cents) {
  const response = await fetch(baseUrl + '/refunds', {
    method: 'POST', body: JSON.stringify({ order, cents }),
  })
  if (!response.ok) throw Error('Refund response unavailable')
  return response.json()
}
