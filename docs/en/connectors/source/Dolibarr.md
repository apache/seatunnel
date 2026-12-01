<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-dolibarr.md';

# Dolibarr

The Dolibarr source reads one Dolibarr REST resource in a bounded job. Install
`connector-http-dolibarr` and set source parallelism to 1. Enable the REST module and grant the
API user read access to the modules for the selected resource.

| Resource | REST path | Identity |
| --- | --- | --- |
| `products` | `/products` | Product ID |
| `product_category_ids` | `/products/{id}/categories` | Category ID, with product as parent |
| `product_categories` | `/categories` | Category ID |
| `customer_invoices` | `/invoices` | Customer invoice ID |
| `customer_invoice_lines` | `/invoices/{id}/lines` | Line ID, with invoice as parent |
| `customers` | `/thirdparties?mode=1` | Third-party ID |
| `supplier_invoices` | `/supplierinvoices` | Supplier invoice ID |
| `supplier_invoice_lines` | `/supplierinvoices/{id}/lines` | Line ID, with invoice as parent |
| `suppliers` | `/thirdparties?mode=4` | Third-party ID |
| `users` | `/users` | Internal user ID |
| `company` | `/setup/company` | Company ID when returned |
| `customer_invoice_payments` | `/invoices/{id}/payments` | Payment reference, with invoice as parent |
| `supplier_invoice_payments` | `/supplierinvoices/{id}/payments` | Payment reference, with invoice as parent |

Product records include stock data when the API user may read it. The company profile requires
administrator access or an installation configured to permit that user.

| Column | Type | Description |
| --- | --- | --- |
| `entity_id` | STRING | Resource ID or payment reference, when provided |
| `parent_id` | STRING | Product or invoice ID for child resources, null for others |
| `modified_at` | BIGINT | Unix seconds of modification time, inherited from the parent for child resources |
| `data` | STRING | Compact JSON with the native resource fields and relationship or price aliases |

Invoice headers exclude embedded lines. Read the line resource separately. Product category
relations expose the product and category IDs. User rows omit API keys and known password
fields. Other resource fields preserve nulls, string amounts and numeric precision.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `api_url` | string | yes | | HTTPS Dolibarr installation URL, including any deployment path and port. The optional `/api/index.php` suffix is accepted |
| `token` | string | yes | | Dolibarr API key, sent in the `DOLAPIKEY` header |
| `resource` | string | yes | | A resource from the table above |
| `start_date` | string | no | | Inclusive ISO-8601 modification bound for dated resources and child parents |
| `page_size` | int | no | 100 | Requested rows per dated page, from 1 to 1000 |
| `max_pages` | int | no | 10000 | Maximum accepted parent and output pages, from 1 to 100000 |
| `connect_timeout_ms` | int | no | 10000 | Per-attempt TCP connection timeout |
| `read_timeout_ms` | int | no | 30000 | Per-attempt socket read timeout |
| `request_deadline_ms` | int | no | 120000 | Total time for a page, including retries |
| `max_attempts` | int | no | 4 | Maximum GET attempts per page, from 1 to 10 |
| `max_response_bytes` | int | no | 8388608 | Independent limits for wire and decoded bytes |
| `tls_trust_certificate` | string | no | | Absolute worker path to an optional PEM or DER trust anchor |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Dolibarr {
    api_url = "https://erp.example.org/dolibarr"
    token = "${DOLIBARR_API_KEY}"
    resource = "customer_invoice_lines"
    start_date = "2025-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## Pagination and recovery

Dolibarr lists are paged by row ID. The modification filter applies locally to the timestamp
returned by the API. Supplier invoices use `tms` with `date_modification` as a fallback. Users
use `datem`, and other dated resources use `date_modification`. With `start_date`, missing
modification times fail the read. A selected parent yields all of its child rows. Omit
`start_date` to read the available inventory. The company profile has no modification bound.

The source verifies the deployment hostname and rejects redirects. Checkpoints preserve page and
row positions. A resumed partial page or active parent page is checked before applying the saved
position. Keep the same installation, API key, resource, modification bound and page settings
during restore. Lists are live and may change between pages. See the
[Dolibarr REST API guide](https://wiki.dolibarr.org/index.php/Module_Web_Services_REST).

## Changelog

<ChangeLog />
