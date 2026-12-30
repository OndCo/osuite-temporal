# Review Temporal Activities with OSuite

Choose a remote Activity that makes one external change. Keep the existing Workflow and Activity implementations. The plugin intercepts the scheduled call and asks Studio for a decision on the Worker that receives it.

## Set up the Worker and Client

Use Node 22 or newer, OSuite 3.4 or newer and Temporal TypeScript 1.28 or newer. CommonJS and ES module projects both work. See [how to install the package](../README.md#install-in-an-app). In Studio, connect a server agent, set its policy and load the base URL, API key and agent ID into your application process. Keep them out of Workflow modules.

The example below assumes your app already supplies Temporal connection options, an Activities object and a Workflow module path.

```ts
import { Client } from '@temporalio/client'
import { Worker } from '@temporalio/worker'
import { OSuite } from 'osuite'
import { OSuitePlugin } from 'osuite-temporal'

const client = new OSuite({
  baseUrl: process.env.OSUITE_BASE_URL!,
  apiKey: process.env.OSUITE_API_KEY!,
  agentId: process.env.OSUITE_AGENT_ID!,
  requestTimeoutMs: 5000,
})

const osuite = new OSuitePlugin({
  client,
  activities: {
    issueRefund: {
      action: ([order, cents]) => {
        if (typeof order !== 'string' || typeof cents !== 'number') throw Error('Invalid refund')
        return {
          action_type: 'refund.create',
          declared_goal: 'Refund a returned item',
          input_summary: { order, cents },
        }
      },
    },
  },
  approval: { pollInterval: '15s', timeout: '1h' },
})

const plugins = [osuite]
const temporal = new Client({ ...clientOptions, plugins })
const worker = await Worker.create({ ...workerOptions, activities, workflowsPath, plugins })
await worker.run()
```

Install the plugin on **every Worker** that can receive the Workflow or its managed Activities, including separate Activity queues. Use the same names, Studio workspace, agent and polling options across replicas. Reserve the Activity name `osuiteWaitForApproval`. The Client alone cannot intercept a write.

For [prebuilt bundles](https://docs.temporal.io/develop/plugins-guide), import `bundleWorkflowCode` from `@temporalio/worker`. Build with `await bundleWorkflowCode({ workflowsPath, plugins })` and pass `workflowBundle` and `plugins` to the Worker in place of `workflowsPath`. Only the names and timing options enter the bundle. A missing Workflow interceptor produces `MissingWorkflowInterceptor` at the managed Activity. Listed Local Activities fail with `ManagedLocalActivity`.

## Choose what to send

The keys in `activities` are registered Activity types. The callback receives the positional arguments as an array. Make it a pure projection to an action type, goal and small review summary. Use stable JSON data and include enough information to distinguish the destination, amount and resource. The SDK sorts object keys and limits the summary to 4,000 characters. The Worker adds the agent, operation ID and a digest of the ID and arguments for approval matching.

Temporal records normal Workflow and Activity inputs and results, including inputs on rescheduling. Pass references instead of raw documents or credentials. Use a Payload Codec if your payloads need encryption. Plugin headers carry scheduling metadata, and the polling Activity receives only the operation ID. The plugin omits raw errors, review responses and payment results from Studio outcome updates.

## Follow a review

1. The Worker calls `createAction`. A matching running action with `allow` or `warn` and no approval may proceed. A block stops the call. Unreadable or contradictory replies fail closed.
2. A pending request ends the first Activity attempt with an internal `OSuiteApprovalRequired` failure. The Workflow interceptor catches it. In Temporal UI, look for **Waiting for OSuite approval · issueRefund · ot_…**. Search Studio by that ID. The same process applies to dual review.
3. One built-in Activity calls `getApprovalStatus` once per attempt. A pending reply, or a short Studio outage, asks Temporal to retry at a fixed interval. The default schedule-to-close timeout is one hour. No Worker slot is held between polls.
4. Approval schedules the original Activity again. A second matching POST must redeem the grant. The Worker checks both IDs, the running state, the decision, reuse flag, approver and timestamps before calling your code. It also checks the ID and status returned by `updateOutcome`.

Allow time for registration, the business call and the outcome update in your Activity timeout. The approval wait has its own budget. Each new schedule gets a fresh Activity timeout. Managed calls heartbeat automatically, using your heartbeat timeout or 10 seconds. These empty heartbeats can replace progress details. Prefer Activities that do not resume from heartbeat details. Cancellation follows Temporal cancellation scopes. An in-flight HTTP call may finish before cancellation is observed. Cancelling a Workflow does not retract a Studio review or undo a payment.

## Resolve ambiguous outcomes

Disable automatic write retries in the target client. A thrown error may arrive after a successful write. Optionally add these callbacks to the Activity rule, using a read-only lookup in your application.

```ts
isDefiniteFailure: error => error instanceof RejectedBeforeSend,
readBack: async ([order], { operationId }) => {
  const receipt = await payments.findRefund({ order, operationId })
  if (!receipt) return { state: 'not_applied' }
  if (!receipt.verified) return { state: 'unknown' }
  return { state: 'applied', result: receipt.result }
},
```

The plugin does not inject an ID into your payment request. Use an existing unique business reference and verify the exact operation, destination and amount. Return the same result shape as the Activity. Use `isDefiniteFailure` only when the write could never have taken effect. A true response records `failed` and ends the Activity without a retry. If your Activity threw an `ApplicationFailure` with a type, the Workflow sees that same type. Other errors become `DefiniteFailure`, without their original text.

| Failure type in the cause chain | Operator action |
| --- | --- |
| `ApprovalDenied`, `ApprovalExpired`, `ApprovalTimeout` | Check the decision and review window. No payment was sent. |
| `RegistrationFailed`, `RegistrationConflict`, `InvalidAdmission`, `ApprovalUnavailable`, `InvalidApproval` | Check the agent, action ID and Studio state before starting anything new. |
| `OutcomeUnknown` | Inspect the destination ledger and any outstanding requests. Studio receives no terminal update. |
| `OutcomeUnconfirmed` | The payment succeeded or was definitely refused, but three attempts to record that in Studio got no answer. Compare the destination with the Studio record. |

Your Activity retry policy covers registration only. If Studio cannot be reached or answers with a server error, Temporal retries with the same ID. The plugin makes the business call once per operation ID. A duplicate-ID 409 leads to read-back. Other conflicts stop the call. An ambiguous exception also enters read-back directly. After a final Activity timeout, a recovery schedule can only read back. An `applied` observation records completion and returns the recovered result. A missing reader, failed lookup, `unknown` or `not_applied` raises non-retryable `OutcomeUnknown`. Absence alone cannot rule out late settlement. Before a new attempt, obtain evidence the previous request cannot settle and arrange a new review.

## Reset and deployment

The Worker hashes the namespace, Workflow ID, [original execution Run ID](https://typescript.temporal.io/api/interfaces/workflow.WorkflowInfo#originalexecutionrunid) and the ordinal of the managed call. The ordinal excludes polls and internal reschedules. Reset preserves the original Run ID, so rewinding to the same call reuses its Studio record. Keep that record for the entire retry and Reset window. Deleting it removes the duplicate check.

Continue-As-New, a new Workflow run from Workflow-level retry, and reusing a Workflow ID can create new operation IDs. A new business call in a loop also gets a new ID. Use destination-side deduplication across runs. Reconcile before resetting across a change of call order or business inputs. Keep in-flight runs on their original bundle and rules. Replay representative histories before moving traffic.

Try the [refund example](../examples/refund/run.mjs) and review the [test plan](../TESTING.md). See also the [OSuite SDK](https://www.npmjs.com/package/osuite/v/3.4.0) and [Temporal TypeScript documentation](https://docs.temporal.io/develop/typescript).
