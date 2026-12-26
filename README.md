# paymenthub-ee-bulk-processor

A Payment Hub EE service that turns an uploaded bulk payment file into many individual payments and drives the whole batch through the workflow.

[![License](https://img.shields.io/badge/License-MPL--2.0-blue.svg)](LICENSE)

## What it does

- Takes a bulk payment file (for example a CSV batch) that was uploaded and starts processing it.
- Splits the batch into single payment instructions and can group them into smaller sub-batches.
- Looks up the parties (payees) for each instruction before the money moves.
- Runs each payment and then collects and aggregates the results back into a batch view.
- Sends progress and final results back through callbacks, and can store files in cloud storage (AWS S3 or Azure Blob).

## How it fits into Payment Hub EE

Payment Hub EE lets a client upload one file with many payments instead of sending them one by one. This service receives the file, stores it and processes it. It reads the batch, breaks it into single payments, checks each party, and hands the payments to the payment connectors that actually move the money. As results come back it puts them together again so the batch can be tracked and reported as a whole. The step-by-step flow is driven by a Zeebe (Camunda) workflow, with Zeebe workers doing the work at each step.

## Tech stack

- Java 21
- Spring Boot 3.4
- Spring MVC for the REST paths, Spring `RestClient` for outgoing HTTP calls
- Zeebe (Camunda) job workers
- Gradle
- Depends on `paymenthub-ee-bom` and `paymenthub-ee-core`

## Upgrade channel first

Upgrade `paymenthub-ee-connector-channel` before this service, to a version that checks `/channel/gsma/transfer` for
repeats (it has the setting `redis.idempotency.optional-header-api-list`). This service sends a row again when the answer
was unclear, with the same `X-CorrelationID` and the same body. That is safe only if channel recognises the repeat. In
channel:

- Keep `redis.idempotency.enabled=true`.
- Keep `/channel/transfer` in `redis.idempotency.apiList`, and `/channel/gsma/transfer` in that list or in
  `redis.idempotency.optional-header-api-list`.
- Keep `redis.idempotency.store=redis`. With `memory`, a restart of channel or a second copy of it makes channel pay a
  repeated row twice.
- With `security.jws.enable=true` channel checks no repeats: see "Repeating a request" in its README.

## How a step fails

The job workers follow core's
[How a step fails](https://github.com/avikganguly01/paymenthub-ee-core/blob/lite/README.md#how-a-step-fails): three
tries in all, 10 and then 60 seconds apart, unless the task in the BPMN sets another number of `retries`.

- After the last try, `initSubBatch`, `batchAccountLookup`, `batchAccountLookupCallback`, `ordering`, `splitting`,
  `deduplicate`, `formatting`, `mergeSubBatch` and `sendFailureCallback` report the failure to the workflow.
- The other workers have no failure branch: after the last try the job stops for a person.
- `batchStatus`, `batchAggregate`, `sendCallback` and `sendFailureCallback` complete their job when the other service
  can't be reached or answers with an error, and say so in the workflow's variables.
- A hand-over of a sub-batch to another workflow (a `BULK` payment mode) is tried once, because a start without an
  answer may have started it.

If Zeebe doesn't get a job's completion, it runs the step again. A callback or an authorization request can then be sent
twice, and a hand-over can start twice.

## A sub-batch listed as failed

`initSubBatch` lists each sub-batch in `initSuccessSubBatches` or `initFailureSubBatches`. **Some rows of a failed
sub-batch may have been paid. Check them before you pay them again.**

- Channel's answer 200 means a row was sent. A 4xx other than 406 and 409 means it was refused and nothing started.
  After any other answer, or none, nobody knows. The rows after such a row are still sent, and then the sub-batch runs
  again. If channel can't be reached, the try ends at that row.
- After a 5xx or a 406, channel answers 409 to the same ID for 24 hours, so the later tries can't find out what became
  of the row.
- Of the rows with the same `request_id` in one sub-batch, only the first is sent, and the sub-batch is listed as
  failed. Spaces around an ID don't make it another one.
- A row whose `request_id` has a control character or one outside Latin-1, such as `१`, isn't sent, and the sub-batch is
  listed as failed. An HTTP header can't carry such a character, so two IDs could reach channel as the same one.
- Rows with the same `request_id` in different sub-batches or batches aren't noticed: channel may take the later one for
  a repeat and not pay it, and its sub-batch still counts as sent.
- A row without a `request_id` gets the ID `<sub-batch file name without .csv>-<position>`. This happens only with
  `config.row-validation.enabled=false`. A new upload of the same file has other file names and pays such a row again.
  In a sub-batch that another tenant handed over, a row without a `request_id` isn't sent.

If merging the result files fails after the last try, the client is told that the batch failed, although its payments
were started. Check the batch before you pay it again.

## Before you upgrade

- Let batches under way finish before you upgrade channel, and again before you upgrade this service. Stop every old copy
  before the first new one starts. Otherwise a step that an old copy began can run again in a new one and pay rows twice.
- Nothing listens on the port that `camel.server-port` (`CAMEL_SERVER_PORT`) set. All paths and health checks are on
  `server.port`.
- `/actuator/health` has no Camel entries any more.
- `http.proxyHost` and `javax.net.ssl.keyStore` no longer apply to the calls named under "Settings".
- With `config.row-validation.enabled=false`, a row without a `request_id` is now paid at `/channel/transfer`.
- On Amazon S3 the service needs the permission `s3:ListBucket`: without it a missing file is answered with 403, and
  the step that asked for it fails.
- Each worker fetches its share of `zeebe.client.max-execution-threads`. A number in
  `zeebe.client.evenly-allocated-max-jobs` wins over that share. If you set either, make them fit together.

## Settings

Any setting can also be set as an environment variable, for example `CAMEL_DISABLE_SSL` for `camel.disable-ssl`.

| Setting | Default | What it is |
|---|---|---|
| `server.port` | 8443 | the port of all paths, and of `/actuator/health` |
| `camel.disable-ssl` | `false` | `true`: the HTTP calls listed under this table accept any certificate and hostname, and a warning at startup says so |
| `zeebe.client.max-execution-threads` | 200 | threads for jobs |

The calls to channel, account-mapper, ops-app, the banks, the authorizer and the callback addresses ignore
`http.proxyHost` and `javax.net.ssl.keyStore`. They wait 5 seconds to connect and 30 seconds for an answer, and are not
sent again or redirected.

The batch authorizer is described in [docs/batch-authorization.md](docs/batch-authorization.md).

## For those who extended this service with Camel routes

The service no longer uses Camel. A route or subclass of your own has to become a controller, service or job worker.

| Route | Replaced by |
|---|---|
| `direct:post-batch-transactions`, `direct:update-incoming-data`, `direct:start-batch-process-csv`, `direct:executeBatch`, `direct:validateFileSyncResponse`, `direct:validate-file`, `direct:pollingOutput` | `BatchIntake` |
| `direct:download-file`, `direct:upload-file`, `direct:get-transaction-array`, `direct:update-file`, `direct:update-file-v2`, `direct:update-result-file` | `BatchFiles` |
| `direct:ordering`, `direct:order-data` | `Ordering` |
| `direct:splitting`, `direct:create-sub-batch-file`, `direct:upload-sub-batch-file`, `direct:generate-sub-batch-entity` | `Splitting` |
| `direct:deDuplication` | `Deduplication` |
| `direct:formatting`, `direct:format-data` | `Formatting` |
| `direct:mergeSubBatch`, `direct:start-merge`, `direct:download-file-to-be-merged` | `MergeBack` |
| `direct:accountLookup`, `direct:send-account-lookup`, `direct:batch-account-lookup`, `direct:accountLookupCallback`, `direct:batch-account-lookup-callback` | `AccountLookups` |
| `direct:batch-aggregate`, `direct:batch-aggregate-response-handler` | `AggregateWorker` |
| `direct:batch-aggregate-api-call`, `direct:get-access-token`, `direct:access-token-fetch`, `direct:access-token-save`, `direct:access-token-error` | `OperationsClient` |
| `direct:sendCallback`, `direct:sendFailureCallback` | `SendCallbackWorker`, `SendFailureCallbackWorker`, `ClientCallbacks` |
| `direct:init-sub-batches`, `direct:validate-payment-mode`, `direct:payment-mode-missing` | `SubBatches` |
| `direct:external-api-call`, `direct:dynamic-payload-setter`, `direct:external-api-response-handler` | `SubBatches`, `ChannelClient` |
| `direct:start-workflow-step1`, `direct:start-workflow-step2`, `direct:start-workflow-step3` | `SubBatches`, `HandOver` |
| `rest:GET:/actuator/health/liveness` | Spring Boot's actuator |
| `rest:GET:/`, `direct:start-batch-process-raw`, `direct:external-api-calling`, `direct:subscribe`, `direct:check-transactions`, `direct:sample-transactions` | nothing |

## Branches

- `dev` is the active development branch — all PRs should target `dev`.
- `main` holds released versions.

## Contributing

See [contributing.md](contributing.md), our [Code of Conduct](CODE_OF_CONDUCT.md) and the [security policy](security.md).
