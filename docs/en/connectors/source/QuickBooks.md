import ChangeLog from '../changelog/connector-http-quickbooks.md';

# Http-QuickBooks

> QuickBooks source connector

## Description

Read one row per invoice from a single QuickBooks Online company through the [Accounting API](https://developer.intuit.com/app/developer/qbo/docs/api/accounting/all-entities/invoice). The connector uses one split. Set `parallelism = 1` and `job.mode = "BATCH"`.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| realm_id | String | Yes | - | Numeric company ID associated with the authorization. |
| token | String | Yes | - | OAuth 2.0 access token with the `com.intuit.quickbooks.accounting` scope, without the Bearer prefix. |
| base_url | String | Yes | - | Use `https://sandbox-quickbooks.api.intuit.com` for sandbox or `https://quickbooks.api.intuit.com` for production. |
| allow_insecure_http | Boolean | No | false | Permit HTTP only for isolated local mock servers with dummy credentials. |
| page_size | Integer | No | 100 | Number of invoices per query, from 1 to 1000. |
| retry | Integer | No | 3 | Retries per page on HTTP 429 or 5xx, from 0 to 10. |

Intuit access tokens typically last 60 minutes. Obtain or renew the token outside the connector before starting the job. Its remaining lifetime must cover the full scan, including retries. The connector does not refresh tokens. HTTP 401 stops the reader immediately without retrying the request. Replace `token` and restart the job from the first page.

The engine may restart the entire job after a reader failure. The Zeta example sets `job.retry.times = 0` so the first 401 stops the job. This disables job restarts for other failures too. It leaves the connector’s 429 and 5xx page retries unchanged. Check the restart policy separately on other engines.

Inject the token through a secret manager. Keep credentials, company IDs and invoices out of shared configurations, logs and error reports. Use dummy credentials only for local HTTP fixtures.

## Output

| Column | Type | Invoice field |
| --- | --- | --- |
| id | STRING | Id |
| doc_number | STRING | DocNumber |
| customer_id | STRING | CustomerRef.value |
| currency | STRING | CurrencyRef.value |
| txn_date | DATE | TxnDate |
| due_date | DATE | DueDate |
| total_amt | DECIMAL(38,6) | TotalAmt |
| balance | DECIMAL(38,6) | Balance |

Only `id` is required. Missing optional fields produce nulls. Amounts outside the declared precision or scale fail the job to avoid rounding.

## Pagination and recovery

The query uses `ORDERBY TxnDate ASC, Id ASC`. Invoice ID breaks ties between invoices with the same transaction date. `STARTPOSITION` starts at 1 and `page_size` sets `MAXRESULTS`. A short or empty page ends the scan. A full final page requires one more request. HTTP 429 and 5xx retry the same position after 1, 2 and 4 seconds by default. Each delay is capped at 30 seconds.

Offset pagination cannot provide a consistent snapshot. In a mock scan with two rows per page, deleting A after reading A and B moved D into position 3, skipping C. Inserting a row before the offset can return B again.

The connector does not checkpoint page offsets. Recovery scans from the first page and can replay rows. Use idempotent upserts keyed by the configured company ID and the output invoice `id`. Upserts cannot recover missed invoices or detect deletions. Reconcile with a full scan when the data is stable if needed.

## Example

This source configuration fragment requires a sink. Choose an access-controlled destination and avoid printing invoices to the console.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  job.retry.times = 0
}
source {
  QuickBooks {
    base_url = "https://sandbox-quickbooks.api.intuit.com"
    realm_id = ${QUICKBOOKS_REALM_ID}
    token = ${QUICKBOOKS_ACCESS_TOKEN}
    page_size = 100
  }
}
```

## Changelog

<ChangeLog />
