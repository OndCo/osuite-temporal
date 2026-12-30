# osuite-temporal

Put a Studio review in front of a Temporal TypeScript Activity such as `issueRefund`. Register the plugin on the Worker and Client. The Workflow still calls `issueRefund(order, cents)`, and the Activity still calls the payment API.

[OSuite](https://osuite.ai) Studio checks each proposed write against your rules, asks a person when a rule says so, and keeps the record of what was approved and what happened.

## Try a refund on your machine

Use Node 22 or newer.

```sh
git clone https://github.com/OndCo/osuite-temporal.git
cd osuite-temporal
npm ci
npm run example
```

The [example](examples/refund/run.mjs) downloads the Temporal CLI on its first run and starts an in-memory Temporal server, a stand-in for Studio and a payment endpoint on loopback. Nothing leaves your machine. A local reviewer approves the refund after the first status check. Look for zero payment requests before approval and one afterward. To use a Temporal CLI you already have, set `TEMPORAL_CLI` to its path.

## Install in an app

```sh
npm install github:OndCo/osuite-temporal osuite
```

The plugin works in CommonJS and ES module projects. It uses the `@temporalio/*` 1.28 packages your app already has, and OSuite 3.4 or newer.

```ts
import { OSuitePlugin } from 'osuite-temporal'

const osuite = new OSuitePlugin({
  client, // an OSuite instance
  activities: {
    issueRefund: {
      action: ([order, cents]) => ({
        action_type: 'refund.create',
        declared_goal: 'Refund a returned item',
        input_summary: { order: String(order), cents: Number(cents) },
      }),
    },
  },
})
const temporal = new Client({ ...clientOptions, plugins: [osuite] })
const worker = await Worker.create({ ...workerOptions, plugins: [osuite] })
```

With a prebuilt bundle, also pass `plugins: [osuite]` to `bundleWorkflowCode`. See the [integration guide](docs/integration-guide.md) for setup, read-back and rollout.

## What operators see

A pending review shows **Waiting for OSuite approval · issueRefund · ot_…** in Temporal. Find that operation ID in Studio. Temporal retries a short status check every 15 seconds by default, for up to an hour. The Worker can do other work between checks. If Studio is briefly unreachable, registration and status checks are retried under the same ID.

On `OutcomeUnknown`, pause the business operation. Check the original request at the destination and reconcile it with the Studio ID before issuing another refund. An empty lookup can precede a late payment.

Only listed remote Activities on participating Workers are governed. Listed Local Activities are rejected. Direct calls, unlisted names, retries inside your payment client and new Workflow Executions are outside this boundary.

[Testing](TESTING.md) · [Apache-2.0](LICENSE)
