# Batch authorization

Before bulk-processor pays a batch, it asks the payer's bank to confirm that the batch can be paid. This is GovStack Payments BB's `getAuthorization()` ([spec v3.0 §9.1.3](https://specs.govstack.global/payments/9-internal-workflows/9.1-g2p-bulk-payment), step 3). vouchers makes the same call before it creates vouchers.

The answer is asynchronous: the authorizer answers the request with 202, then posts Y or N to the callback URL.

The spec's API files, in [GovStackWorkingGroup/bb-payments](https://github.com/GovStackWorkingGroup/bb-payments) `api/G2P API YAMLs/`:

- [`GetAuthorizationRequest.yml`](https://github.com/GovStackWorkingGroup/bb-payments/blob/main/api/G2P%20API%20YAMLs/GetAuthorizationRequest.yml) (v1.0.1): the request to the payer's bank;
- [`GetAuthorizationResponse.yml`](https://github.com/GovStackWorkingGroup/bb-payments/blob/main/api/G2P%20API%20YAMLs/GetAuthorizationResponse.yml) (v1.0.1): the callback with the answer.

PH-EE's authorizer is connector-ams-mifosx (PHEE-493). It checks the payer's balance in Mifos X.

## Settings

| Setting | Environment variable | Default | What it is |
|---|---|---|---|
| `config.authorization.enabled` | `CONFIG_AUTHORIZATION_ENABLED` | `true` | Whether batches are authorized at all |
| `batch-authorization.contactpoint` | `BATCH_AUTHORIZATION_CONTACTPOINT` | none | The authorizer's base URL, for example `http://paymenthub-ee-connector-ams-mifosx:80` in Gazelle |
| `batch-authorization.endpoint` | `BATCH_AUTHORIZATION_ENDPOINT` | `/batches/` | The path before the batch ID |
| `batch-authorization.callback-url` | `BULK_PROCESSOR_CALLBACK_URL` | `https://bulk-processor.mifos.gazelle.test/authorization/callback` | Where the authorizer posts its answer |

There is no default authorizer. If authorization is on and `batch-authorization.contactpoint` is not set, the authorization job fails with an incident that names the setting. Set it, or turn authorization off.

Until PHEE-411, the authorizer was set by `mock-payment-schema.contactpoint` and `mock-payment-schema.endpoints.authorization`, and it defaulted to the mock-payment-schema service. Those names still work for one release, with a warning at startup. If both the old and the new name are set, the new one is used.

vouchers has the same two settings, also under `batch-authorization.*`. Its old names were `mock_schema.hostname` and `mock_schema.endpoints.batch_auth`.

## The request

```
POST {contactpoint}{endpoint}{batchId}?command=authorize
X-Client-Correlation-ID: <the Zeebe job key>
X-CallbackURL: <batch-authorization.callback-url>
Platform-TenantId: <the payer's tenant>
Content-Type: application/json

{
  "batchId": "...",
  "payerIdentifier": "...",
  "payerIdentifierType": "MSISDN",
  "currency": "USD",
  "amount": "1250.00"
}
```

The authorizer answers `202`. bulk-processor accepts any 2xx; an error status fails the job, which is tried three times in all and then stops for a person.

bulk-processor doesn't send the request when the batch has no single payer or no currency. It declines the batch itself, with the reason.

## The callback

```
POST {callback-url}
Content-Type: application/json

{ "clientCorrelationId": "...", "status": "Y", "reason": "..." }
```

`status` is `Y` (the batch is paid) or `N` (the batch is declined, and `reason` says why).

## How PH-EE differs from the spec

| | Spec | PH-EE | Why |
|---|---|---|---|
| Callback header | `X-Callback-URL` | `X-CallbackURL` | PH-EE's name everywhere. connector-ams-mifosx accepts both |
| Batch ID in the body | `batchID` | `batchId` | PH-EE's name everywhere |
| `amount` | a number | a string, such as `"1250.00"` | The request class holds it as text. connector-ams-mifosx reads either |
| `Platform-TenantId` header | not in the spec | sent with the payer's tenant | The payer's bank holds more than one tenant. connector-ams-mifosx requires it |
| `payerIdentifierType` in the body | not in the spec | sent, and optional | It says what `payerIdentifier` is (`MSISDN`, `ACCOUNT_ID`, ...). Without it, connector-ams-mifosx uses its own default type |
| `clientCorrelationId` length | 20 characters in the request, 12 in the callback | the Zeebe job key, up to 19 digits | It fits the request's limit but not the callback's |
