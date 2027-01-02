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

import ChangeLog from '../changelog/connector-meilisearch.md';

# Meilisearch

The sink sends batches of documents to a Meilisearch index. Each insert or update-after row replaces the document with the same primary key. Use an existing index whose primary key matches the source field.

## Supported versions

Tested with Meilisearch 1.59.0 on the Zeta engine in batch mode.

## Sink options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| host | string | Yes | | Base URL of the Meilisearch server. |
| index | string | Yes | | Target index UID. |
| primary_key | string | Yes | | Source field containing a stable, non-null document ID. |
| api_key | string | No | | Key with permission to write documents and read task status. |
| batch_size | int | No | 100 | Maximum number of documents in one request. |
| max_batch_bytes | int | No | 5242880 | Maximum UTF-8 bytes per request, including brackets and commas. |
| request_timeout | int | No | 30000 | Total milliseconds allowed for submitting a batch and waiting for the indexing result. |

The sink starts a new batch if adding the next document would exceed `max_batch_bytes`. If one document and its enclosing brackets exceed the limit, the job fails without sending that document or including its contents in the error.

The sink accepts up to 64 KiB per HTTP response when submitting documents or polling a task. A larger response fails the batch before the checkpoint can advance.

## Example

```hocon
sink {
  Meilisearch {
    host = "http://localhost:7700"
    index = "products"
    primary_key = "sku"
  }
}
```

## Checkpoints and replay

HTTP 202 means that Meilisearch queued a task. At a checkpoint the sink flushes buffered rows and waits for indexing to succeed. A failed or canceled task, or a timeout, fails the attempt. If the submission response was lost, Meilisearch may still have indexed the batch. If the sink received the task UID before timing out, use that UID to check the task in Meilisearch.

Recovery can submit the same documents again. For a given ID, send all updates through a single writer in a repeatable order. Suppose a batch wrote revisions 1 and 2 before the failure. Readers can see revision 1 again during replay, then revision 2 once recovery finishes. If another job wrote revision 9 in the meantime, replay can overwrite it. Meilisearch uses the order in which it receives replacements and does not compare a document's revision field.

## Changelog

<ChangeLog />
