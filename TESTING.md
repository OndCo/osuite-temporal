# Test plan

## Run locally

Use Node 22 or newer. The Temporal testing SDK downloads Temporal CLI 1.11.0 on the first run. To use a copy you already have, set `TEMPORAL_CLI` to its absolute path.

```sh
npm ci
npx --no-install tsc --noEmit
npm test
npm run example
npm pack --dry-run
```

Run from the repository root. The test command compiles TypeScript, starts the full in-memory dev server on a free loopback port and runs the Node test suite. No account or external service credentials are needed.

## Integration tests

[The suite](test/integration.test.mjs) runs the real OSuite client against [a local HTTP server](examples/refund/local.mjs). The server matches review fingerprints, tracks votes and expiry, consumes an approved request in one synchronous state transition and returns 409 on duplicate creation. It keeps the payment endpoint deliberately permissive. Every POST counts, even if a receipt already exists.

- **Routing and identity.** Run remote and local calls with and without the Workflow interceptor. Compare action IDs across parallel calls, retries, Continue-As-New, ID reuse and an actual Reset to the first Workflow Task.
- **Decisions.** Check direct permission, warnings, blocks, single and dual approval, missing status, rejection, expiration during review and at redemption, altered replies and wait timeout. While review is pending, run another call on the only Activity slot.
- **Races.** A test interceptor on the real Worker delivers the rescheduled Activity twice concurrently. Assert HTTP 202 for initial registration, one 200 and one 409 on redemption, one successful invocation and one payment POST.
- **Uncertainty.** Drop registration replies before and after persistence. Drop one registration, one status check and one outcome update during the same run. Lose a payment response, fail a reader, return an inconclusive observation, fail the outcome update and time out with one or five attempts. Assert both the destination count and the presence or absence of a terminal PATCH.
- **Module formats.** Load the plugin and the OSuite client with `import` and with `require()`.
- **Cancellation and data.** Cancel while polling and during a write. Run past a heartbeat timeout. Decode service payloads and inspect binary history fields for the test key and private error text. Check the polling input and Summary separately from the application's own inputs.

## End-to-end and replay checks

Run `npm run example` to exercise automatic bundling, approval and a completed refund. The example exits with an error unless the payment count goes from zero to one and Studio records completion.

In `crash`, a child Worker hangs after the destination accepts the POST. Kill it with SIGKILL, await process exit, then start a different Worker against the same queue. Require one scheduled Activity, attempt two, the original ID, a recovered receipt, one payment and a completed record.

Use `maxCachedWorkflows: 0` so Workflow Tasks rebuild state from history. Separately fetch completed approval and crash histories, snapshot all Studio requests, destination reads and payment POSTs, and call `Worker.runReplayHistory`. All three totals must stay unchanged. The approval history must have two user schedules and a single polling schedule across multiple attempts, with no Workflow polling timers.

## Regression policy

Run the matrix on every push and pull request. Investigate any extra target request, missing terminal update for a confirmed result, unexpected terminal update for an ambiguous result, replay divergence or skipped case. Add each newly observed failure to the HTTP fixture and assert its destination count. Keep the suite below 90 seconds on a prepared checkout.

Before upgrading Temporal or changing the header, managed list or command sequence, collect representative histories from the previous release in a controlled environment. Replay those with the candidate bundle and the original Workflow IDs. The automated suite generates current-version histories only. Stage incompatible changes on a separate queue and let existing runs drain.

Before deploying, repeat the refund exercise against a sandbox workspace and a disposable payment target. Verify real reviewer permissions, grant timestamps, duplicate-ID responses, outcome reconciliation and retention across the intended Reset window. The local tests do not exercise production services.
