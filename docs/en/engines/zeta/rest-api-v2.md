# RESTful API V2

SeaTunnel has a monitoring API that can be used to query status and statistics of running jobs, as well as recent
completed jobs. The monitoring API is a RESTful API that accepts HTTP requests and responds with JSON data.

:::tip
This API is provided by the SeaTunnel Engine (Zeta) server, so it is only available for jobs running on the Zeta
engine. It is not available when a job runs on the Flink or Spark engine; use that engine's own tooling to submit
and monitor jobs in that case.
:::

## Overview

The v2 API and the Web UI are both served by the embedded Jetty server. Jetty starts only when
`seatunnel.engine.http.enable-http = true` or `enable-https = true`.

There are two different "default" sources that are easy to mix up:

- Code defaults: `enable-http = false`, `enable-https = false`, `port = 8080`, `context-path = ""`, `enable-dynamic-port = false`, `port-range = 100`, `upload-max-file-size-mb = 10`, `upload-max-request-size-mb = 10`, `log-response-max-size-mb = 64`
- The packaged `seatunnel.yaml` example: it already sets `enable-http: true` and `port: 8080`

As a result, if you start SeaTunnel with the packaged configuration, the Web UI and REST API usually
listen on `http://<host>:8080/`. If you build a minimal config yourself, rely on code defaults, or
remove `enable-http`, Jetty will not start by default.

Use the following configuration for a fixed port:

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
```

If you want Jetty to choose the first free port between `port` and `port + port-range`, enable
dynamic ports explicitly:

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      enable-dynamic-port: true
      port-range: 100
```

`context-path` can also be configured as follows:

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      context-path: /seatunnel
```

The size of an uploaded config file is bounded, so a single request cannot fill the master's temp
directory or exhaust its heap. Both limits apply to `/submit-job/upload` only, and a value of `0`
or below means unlimited:

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      upload-max-file-size-mb: 10
      upload-max-request-size-mb: 10
      log-response-max-size-mb: 64
```

## Web UI and Port 8080 Troubleshooting

- If `http://<host>:8080/` is unreachable, first check whether `seatunnel.engine.http.enable-http` or `enable-https` is actually enabled. The `network.rest-api.enabled` setting in `hazelcast.yaml` does not replace the Jetty switch.
- If HTTP and `enable-dynamic-port = true` are enabled, the actual listening port may not be 8080. Jetty chooses the first available port between `port` and `port + port-range`. Use the Jetty startup log `SeaTunnel REST service started on http port xxx` as the source of truth. `/logs` and `/loggers?scope=cluster` resolve and report each member's actual bound HTTP port. The configured `port` remains unchanged, including when members share an HTTP configuration object.
- If `context-path = /seatunnel`, both the Web UI and REST endpoints move under that prefix. For example, the overview endpoint becomes `/seatunnel/overview`.
- The Web UI static resources and REST endpoints share the same Jetty service. If Jetty does not start, both are unavailable together.
- If the address bar shows a Web UI route such as `/#/overview` but the page is the Jetty `HTTP ERROR 404 Not Found` page with `URI: /%23/overview`, the client sent the URL fragment percent-encoded. A node that serves the Web UI answers such a `GET` or `HEAD` request with `302` and `Location: <context-path>/#<route>`, so the browser lands on the route it meant to open. `curl -i --path-as-is 'http://<host>:8080/%23/overview'` shows that redirect, and when `context-path` is configured the redirect keeps the prefix.

## Enable HTTPS

Please refer [security](security.md)

## API reference

The [OpenAPI 3.1 contract for the read-only REST v2 subset](openapi-v2.yaml) currently covers `GET /overview` and `GET /resource/workers` only. Other endpoints below remain documented here but are not yet included in the machine-readable contract. The spec is maintained alongside the servlet route registrations and response tests. Configure the generated client's base URL for your listener, port, and optional context path. Basic authentication depends on your server configuration; use HTTPS when sending credentials beyond localhost.

### Get Connector Option Rules

<details>
 <summary><code>GET</code> <code><b>/option-rules?type=source&plugin=FakeSource</b></code> <code>(Returns the full runtime OptionRule metadata of a connector.)</code></summary>

#### Parameters

> |  name  |   type   | data type |                            description                             |
> |--------|----------|-----------|--------------------------------------------------------------------|
> | type   | required | string    | plugin type, supports `source`, `sink` and `transform`             |
> | plugin | required | string    | connector factory identifier, for example `FakeSource` or `Console` |

#### Responses

```json
{
  "engineType": "seatunnel",
  "pluginType": "source",
  "pluginName": "FakeSource",
  "optionRule": {
    "optionalOptions": [
      {
        "key": "row.num",
        "type": "java.lang.Integer",
        "defaultValue": 5,
        "description": "The total number of data generated per degree of parallelism",
        "fallbackKeys": [],
        "optionValues": null
      }
    ],
    "requiredOptions": [
      {
        "ruleType": "EXCLUSIVE",
        "options": [
          {
            "key": "schema",
            "type": "org.apache.seatunnel.api.table.catalog.TableSchema",
            "defaultValue": null,
            "description": "The schema of the upstream table",
            "fallbackKeys": [],
            "optionValues": null
          }
        ]
      },
      {
        "ruleType": "CONDITIONAL",
        "options": [
          {
            "key": "string.template",
            "type": "java.util.List<java.lang.String>",
            "defaultValue": null,
            "description": "The template list of string type that connector generated, if user configured it, connector will randomly select an item from the template list",
            "fallbackKeys": [],
            "optionValues": null
          }
        ],
        "expression": "'string.fake.mode' == TEMPLATE",
        "expressionTree": {
          "condition": {
            "option": {
              "key": "string.fake.mode",
              "type": "org.apache.seatunnel.connectors.seatunnel.fake.config.FakeSourceOptions$FakeMode",
              "defaultValue": "RANDOM",
              "description": "The fake mode of generating string data",
              "fallbackKeys": [],
              "optionValues": [
                "RANDOM",
                "TEMPLATE"
              ]
            },
            "expectValue": "TEMPLATE",
            "compareOperator": null,
            "compareOption": null,
            "conditionOperator": "EQUAL",
            "conditionOperatorCategory": "EQUALITY",
            "operator": null,
            "next": null
          },
          "operator": null,
          "next": null
        }
      }
    ],
    "conditionRules": [],
    "valueConstraints": [
      {
        "expression": "'row.num' >= 0",
        "conditionTree": {
          "option": {
            "key": "row.num",
            "type": "java.lang.Integer",
            "defaultValue": 5,
            "description": "The total number of data generated per degree of parallelism",
            "fallbackKeys": [],
            "optionValues": null
          },
          "expectValue": 0,
          "compareOperator": ">=",
          "compareOption": null,
          "conditionOperator": "GREATER_OR_EQUAL",
          "conditionOperatorCategory": "NUMERIC",
          "operator": null,
          "next": null
        }
      },
      {
        "expression": "'port' must be between 1 and 65535",
        "conditionTree": {
          "option": {
            "key": "port",
            "type": "java.lang.Integer",
            "defaultValue": null,
            "description": "Server port",
            "fallbackKeys": [],
            "optionValues": null
          },
          "expectValue": "must be between 1 and 65535",
          "compareOperator": "extension",
          "compareOption": null,
          "conditionOperator": "EXTENSION",
          "conditionOperatorCategory": "EXTENSION",
          "operator": null,
          "next": null
        }
      }
    ]
  }
}
```

**Notes:**
- The response is resolved from runtime plugin discovery, so it follows the connector version installed on the server.
- `requiredOptions[].ruleType` can be `ABSOLUTELY_REQUIRED`, `EXCLUSIVE`, `BUNDLED`, or `CONDITIONAL`.
- `optionRule.conditionRules` recursively exposes nested conditional option rules and is an empty array when the connector does not define nested rules.
- For conditional rules, both `expression` and `expressionTree` are returned for dynamic form rendering.
- Conditional required options and nested rules store each predicate in `expressionTree.condition`. The expression node links to the next predicate. This excerpt shows the links for `A OR B AND C`, which evaluates as `A || (B && C)`. Only the option keys and links are shown.

  ```json
  {
    "expressionTree": {
      "condition": {"option": {"key": "a"}},
      "operator": "OR",
      "next": {
        "condition": {"option": {"key": "b"}},
        "operator": "AND",
        "next": {"condition": {"option": {"key": "c"}}}
      }
    }
  }
  ```

- In standalone `valueConstraints[].conditionTree`, the condition nodes themselves carry `operator` and `next`. The CLI uses the same precedence. [CLI metadata export](../../architecture/configuration-and-option-system.md#export-connector-metadata)
- `optionRule.valueConstraints` describes value-level validation rules such as numeric ranges, string patterns, and cross-field comparisons. Each entry provides a human-readable `expression` string alongside a structured `conditionTree` for programmatic use. This array is empty when the connector does not define any value constraints.
- Within `conditionTree`, the `compareOperator` field is `null` for `EQUAL` and otherwise uses the operator symbol exposed by the runtime rule (for example `>=`, `is not blank`, or `extension`). The `compareOption` field is populated only for cross-field comparisons.
- `conditionOperator` is a stable operator identifier. Possible values include `EQUAL`, `GREATER_OR_EQUAL`, `NOT_BLANK`, `FIELD_LESS_THAN`, `EXTENSION`, etc. `conditionOperatorCategory` indicates the operator category, such as `NUMERIC`, `STRING`, `COLLECTION`, `EQUALITY`, `EXTENSION`, etc.
- For `EXTENSION` conditions, `expectValue` carries the rule description text returned by `ConditionExtension.description()`.

</details>

------------------------------------------------------------------------------------------

### Returns an overview over the Zeta engine cluster.

<details>
 <summary><code>GET</code> <code><b>/overview?tag1=value1&tag2=value2</b></code> <code>(Returns an overview over the Zeta engine cluster.)</code></summary>

#### Parameters

> |   name   |   type   | data type |                                             description                                              |
> |----------|----------|-----------|------------------------------------------------------------------------------------------------------|
> | tag_name | optional | string    | the tags filter, you can add tag filter to get those matched worker count, and slot on those workers |

#### Responses

```json
{
    "projectVersion":"3.1.1-SNAPSHOT",
    "gitCommitAbbrev":"DeadD0d0",
    "totalSlot":"0",
    "unassignedSlot":"0",
    "workers":"1",
    "runningJobs":"0",
    "pendingJobs":"0",
    "finishedJobs":"0",
    "failedJobs":"0",
    "cancelledJobs":"0"
}
```

**Notes:**
- If you use `dynamic-slot`, the `unassignedSlot` is always `0` because dynamic slots are created on demand and never pre-registered; `totalSlot` reflects the number of slots currently assigned to jobs. When you set `dynamic-slot: false` with a fixed slot number, it will return the correct total and unassigned slot number
- If the url has tag filter, the `workers`, `totalSlot` and `unassignedSlot` will return the result on the matched worker. but the job related metric will always return the cluster level information.

</details>

------------------------------------------------------------------------------------------

### Query Worker Resources

<details>
 <summary><code>GET</code> <code><b>/resource/workers</b></code> <code>(Returns the current resource snapshot for registered workers.)</code></summary>

#### Parameters

None.

#### Responses

```json
{
  "available": true,
  "collectedAt": 1723017600000,
  "workers": [
    {
      "address": "10.0.0.8:5801",
      "tags": {"region": "us-west"},
      "totalSlots": 4,
      "freeSlots": 1,
      "usedSlots": 3,
      "dynamicSlot": false,
      "totalCpuCores": 8,
      "availableCpuCores": 2,
      "totalHeapMemoryBytes": 17179869184,
      "availableHeapMemoryBytes": 4294967296,
      "cpuUsage": 0.42,
      "memUsage": 0.58,
      "runningJobIds": [123456789]
    },
    {
      "address": "10.0.0.9:5801",
      "tags": {},
      "totalSlots": 2,
      "freeSlots": 0,
      "usedSlots": 2,
      "dynamicSlot": true,
      "totalCpuCores": 8,
      "availableCpuCores": 4,
      "totalHeapMemoryBytes": 17179869184,
      "availableHeapMemoryBytes": 8589934592,
      "cpuUsage": 0.35,
      "memUsage": 0.41,
      "runningJobIds": [123456789]
    }
  ]
}
```

**Notes:**

- Fixed-slot workers return `totalSlots`, `usedSlots`, and `freeSlots`.
- Dynamic-slot workers do not have a fixed slot capacity. For them, `totalSlots` is the number of currently tracked assigned and unassigned slots, while `freeSlots` is the currently unassigned count. Use `dynamicSlot` together with the CPU and heap fields when interpreting capacity.
- `available` is `false` when the master resource snapshot cannot be read, including the master-election window. In that case, `workers` is empty and clients should retry instead of interpreting the response as an empty cluster.
- `collectedAt` is the timestamp in milliseconds when the master built this response. Worker values come from the latest resource-manager heartbeat and are not an atomic sample with `/system-monitoring-information`.
- Resource and usage fields are omitted until the worker heartbeat contains those values.
- When worker groups are enabled, each worker also returns `workerName`, the name that identifies it in worker groups, and `workerGroups`, the groups it is scheduled in. `workerGroups` is empty for a worker that reports a name another worker already owns, and for every worker while no job is placed with the worker groups (`state` of `GET /worker-groups` is not `READY`). Both fields are omitted while worker groups are disabled.

</details>

------------------------------------------------------------------------------------------

### Query Worker Groups

<details>
 <summary><code>GET</code> <code><b>/worker-groups</b></code> <code>(Returns the worker groups, their members and whether each member is registered.)</code></summary>

#### Parameters

None.

#### Responses

```json
{
  "available": true,
  "collectedAt": 1723017600000,
  "enabled": true,
  "state": "READY",
  "version": 3,
  "groups": [
    {
      "name": "default",
      "builtIn": true,
      "registeredMembers": 2,
      "totalSlots": 8,
      "freeSlots": 5,
      "members": [
        {"name": "worker-a", "registered": true, "address": "[10.0.0.8]:5802"},
        {"name": "worker-b", "registered": true, "address": "[10.0.0.9]:5802"}
      ]
    },
    {
      "name": "A",
      "builtIn": false,
      "registeredMembers": 2,
      "totalSlots": 8,
      "freeSlots": 5,
      "members": [
        {"name": "worker-a", "registered": true, "address": "[10.0.0.8]:5802"},
        {"name": "worker-b", "registered": true, "address": "[10.0.0.9]:5802"}
      ]
    },
    {
      "name": "B",
      "builtIn": false,
      "registeredMembers": 1,
      "totalSlots": 4,
      "freeSlots": 2,
      "members": [
        {"name": "worker-b", "registered": true, "address": "[10.0.0.9]:5802"},
        {"name": "worker-c", "registered": false}
      ]
    }
  ],
  "excludedFromDefault": ["worker-c"]
}
```

**Notes:**

- `enabled` is `false` when worker groups are disabled. In that case `groups` is empty. See [Resource Isolation](resource-isolation.md) for the configuration.
- `state` tells whether jobs are placed with the worker groups. It is `READY` in normal operation. With `UNREADABLE` or `RECOVERING` no job is placed until the worker groups have been recovered, see [Recover Worker Groups](#recover-worker-groups). It is omitted while worker groups are disabled.
- `version` goes up by one with every accepted change of the worker groups. It also goes up each time a node becomes the active master, see [Resource Isolation](resource-isolation.md#where-the-definition-is-kept). It is `0` only while worker groups are disabled. A change can be made to depend on it, see [Change Worker Groups](#change-worker-groups).
- `unreadableVersion` and `unreadableDocument` are only returned while `state` is `UNREADABLE` or `RECOVERING`. They are the version and the text of the stored worker groups that cannot be read, exactly as stored. While `state` is `UNREADABLE`, `version` is that version and `groups` is empty.
- `groups` lists the built-in `default` group first and then the defined groups in the order they were defined. `excludedFromDefault` lists the workers that were removed from `default`; its members are all other registered workers.
- A member with `registered` set to `false` is listed in the group but no registered worker currently owns that name, so it has no `address`.
- `totalSlots` and `freeSlots` add up the registered members of a group and are for display only. A worker that belongs to several groups is counted in each of them, so the values of different groups must not be added together, and a group does not reserve these slots.
- `available` is `false` when the master snapshot cannot be read. Clients should retry instead of interpreting the response as a cluster without groups.

</details>

------------------------------------------------------------------------------------------

### Change Worker Groups

Each request changes one group, or one worker of a group. The groups that a request does not name stay as they are, so nothing has to be read or sent again.

| Request                                         | What it does                                                    |
|-------------------------------------------------|-----------------------------------------------------------------|
| `POST /worker-groups/:group`                    | Creates the group, or replaces all members of an existing group. |
| `DELETE /worker-groups/:group`                  | Deletes the group.                                              |
| `POST /worker-groups/:group/workers/:worker`    | Adds one worker to the group.                                   |
| `DELETE /worker-groups/:group/workers/:worker`  | Removes one worker from the group.                              |

The four requests accept the same query parameter and answer in the same way.

#### Query Parameters

> | Parameter Name | Required | Type | Description                                                                                                                                                                  |
> |----------------|----------|------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | version        | optional | long | The `version` returned by `GET /worker-groups`. The change is applied only while the worker groups are still at that version. Without it the change is applied to the worker groups as they are. |

#### Responses

A change that is applied returns the worker groups after the change. The response has the same fields as `GET /worker-groups`, with the new `version`.

A request that is not applied changes nothing and returns:

```json
{
  "status": "fail",
  "message": "Worker 'worker-d' is not a member of worker group 'A'."
}
```

| HTTP status | Meaning                                                                                                                                                                              |
|-------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `400`       | The request is malformed: the path or the body is wrong, a name is invalid, a query parameter is unknown, the built-in `default` group is created, replaced or deleted, or worker groups are disabled. |
| `404`       | The group is not defined, or the worker to remove is not a member of the group.                                                                                                      |
| `409`       | The request conflicts with the current state: `version` is outdated, the group to delete is used by running or pending jobs, the stored worker groups cannot be read (`state` is `UNREADABLE`), or another master took over while the request was handled. Read the worker groups again before you retry. |

<details>
 <summary><code>POST</code> <code><b>/worker-groups/:group</b></code> <code>(Creates a worker group, or replaces all members of an existing one.)</code></summary>

#### Body

The worker names of the group as a JSON array. The body is required. Send `[]` for a group without members.

```json
["worker-a", "worker-b"]
```

#### Example

`curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a", "worker-b"]'`

- A group name may only contain letters, digits, `-`, `_` and `.`, and must be 1 to 63 characters long.
- A worker name is the `worker-name` of a worker, or its address in the form `host:port` when it has none. It must not contain whitespace or `/`.
- A worker that has not registered yet can be named. It is used as soon as a worker with that name registers.

</details>

<details>
 <summary><code>DELETE</code> <code><b>/worker-groups/:group</b></code> <code>(Deletes a worker group.)</code></summary>

#### Example

`curl -X DELETE http://localhost:8080/worker-groups/A`

The workers of the group stay registered and keep their other groups. A group that running or pending jobs use cannot be deleted and the request is answered with `409`, but the members of such a group can be changed. The same applies to the group of a job that is being submitted. Right after a master takes over, a deletion is also answered with `409` until that master has restored the running jobs.

</details>

<details>
 <summary><code>POST</code> <code><b>/worker-groups/:group/workers/:worker</b></code> <code>(Adds one worker to a group.)</code></summary>

#### Example

`curl -X POST http://localhost:8080/worker-groups/A/workers/worker-c`

The group must be defined. A worker is not added to a group that does not exist, so that a misspelled group name is answered with `404` instead of creating a group.

With `default` as the group, a worker that was removed from the built-in group is put back into it:

`curl -X POST http://localhost:8080/worker-groups/default/workers/worker-c`

</details>

<details>
 <summary><code>DELETE</code> <code><b>/worker-groups/:group/workers/:worker</b></code> <code>(Removes one worker from a group.)</code></summary>

#### Example

`curl -X DELETE http://localhost:8080/worker-groups/A/workers/worker-c`

The worker stays registered and keeps its other groups. A worker that is not a member of the group is answered with `404`.

With `default` as the group, the worker is removed from the built-in group. It is then only used by jobs of the groups it is a member of:

`curl -X DELETE http://localhost:8080/worker-groups/default/workers/worker-c`

</details>

**Notes:**

- A change takes effect for the slots that are requested after it. Jobs that are already running are not moved. See [Resource Isolation](resource-isolation.md) for the details.
- A request that asks for what is already there, such as adding a worker that is a member, succeeds and keeps the `version`.
- Changes are applied one after another, so requests that change different groups or workers at the same time all succeed. A change that takes two requests, such as moving a worker from one group to another, is not atomic.
- The built-in `default` group has no member list. Every worker belongs to it until the worker is removed from it, so only the requests on `/worker-groups/default/workers/:worker` apply to it.
- The requests can be sent to any node that serves the REST API. They are applied by the active master.
- A change that is answered with `200` is stored, and a master that takes over later starts from it. A request that arrives while another master takes over can be answered with `409`: it never replaces the worker groups of the new master. Read the worker groups again and repeat the request if the change is not there.
- The endpoints are protected in the same way as the other endpoints: enable `enable-basic-auth` to require credentials, see [Security](security.md).

------------------------------------------------------------------------------------------

### Recover Worker Groups

These two requests are only needed when `GET /worker-groups` returns `UNREADABLE` or `RECOVERING` as `state`: the stored worker groups could not be read, and no job is placed until they have been recovered and checked. See [Resource Isolation](resource-isolation.md#when-the-stored-definition-cannot-be-read) for what happens in that case.

| Request                       | What it does                                                                                                                          |
|-------------------------------|---------------------------------------------------------------------------------------------------------------------------------------|
| `POST /recover-worker-groups` | Puts the newest stored version that can be read back in place. Jobs are still not placed; the worker groups can be changed again.     |
| `POST /resume-worker-groups`  | Lets jobs be placed again, with the worker groups as they are now.                                                                    |

Both requests have no body and accept the optional `version` query parameter of [Change Worker Groups](#change-worker-groups). They return the worker groups after the request, with the same fields as `GET /worker-groups`, and are rejected in the same way as a change.

| HTTP status | Meaning                                                                                                                                                                 |
|-------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `400`       | The request is malformed: a path follows the URL, a query parameter is unknown, or worker groups are disabled.                                                           |
| `409`       | The request does not fit `state`, `version` is outdated, or another master took over while the request was handled. Only `UNREADABLE` can be recovered and only `RECOVERING` can be resumed. |

<details>
 <summary><code>POST</code> <code><b>/recover-worker-groups</b></code> <code>(Puts the newest readable version of the worker groups back in place.)</code></summary>

#### Example

`curl -X POST http://localhost:8080/recover-worker-groups`

#### Responses

```json
{
  "available": true,
  "collectedAt": 1723017600000,
  "enabled": true,
  "state": "RECOVERING",
  "version": 5,
  "groups": [
    {
      "name": "default",
      "builtIn": true,
      "registeredMembers": 1,
      "totalSlots": 4,
      "freeSlots": 4,
      "members": [
        {"name": "worker-a", "registered": true, "address": "[10.0.0.8]:5802"}
      ]
    },
    {
      "name": "A",
      "builtIn": false,
      "registeredMembers": 1,
      "totalSlots": 4,
      "freeSlots": 4,
      "members": [
        {"name": "worker-a", "registered": true, "address": "[10.0.0.8]:5802"}
      ]
    }
  ],
  "excludedFromDefault": [],
  "unreadableVersion": 4,
  "unreadableDocument": "{\"version\":4,\"groups\":{\"A\":[\"worker-a\",\"worker"
}
```

- The newest stored version below the unreadable one that can be read becomes the worker groups again. It is stored under a new `version`, above the unreadable one, so the version never goes down. If no stored version can be read, the worker groups start without any group.
- The recovered worker groups are older than the ones that were lost. Compare `groups` and `excludedFromDefault` with `unreadableDocument`, and repeat the changes that are missing with the requests of [Change Worker Groups](#change-worker-groups).
- Nothing that is stored is removed by this request.

</details>

<details>
 <summary><code>POST</code> <code><b>/resume-worker-groups</b></code> <code>(Lets jobs be placed with the recovered worker groups.)</code></summary>

#### Example

`curl -X POST 'http://localhost:8080/resume-worker-groups?version=6'`

- The response has `READY` as `state` and a new `version`. `unreadableVersion` and `unreadableDocument` are no longer returned, because the stored document that could not be read is removed.
- With `version`, placement is only resumed while the worker groups are still at the version you checked.
- Jobs that waited for this start. Jobs that were rejected in the meantime are not submitted again by the server.

</details>

------------------------------------------------------------------------------------------

### Query An Overview And State Of Running Jobs

<details>
 <summary><code>GET</code> <code><b>/running-jobs?page=1&rows=10</b></code> <code>(Query an overview over running jobs and their current state.)</code></summary>

#### Parameters

> | name  |   type   | data type | description                                                                       |
> |-------|----------|-----------|-----------------------------------------------------------------------------------|
> | page  | optional | int       | page number.                                                                      |
> | rows  | optional | int       | page size.                                                                        |

#### Responses

```json
[
  {
    "jobId": "",
    "jobName": "",
    "jobStatus": "",
    "envOptions": {
    },
    "createTime": "",
    "startTime": "",
    "jobDag": {
      "jobId": "",
      "envOptions": [],
      "vertexInfoMap": [
        {
          "vertexId": 1,
          "type": "",
          "vertexName": "",
          "tablePaths": [
            ""
          ]
        }
      ],
      "pipelineEdges": {}
    },
    "pluginJarsUrls": [
    ],
    "isStartWithSavePoint": false,
    "metrics": {
      "SourceReceivedCount": "",
      "SinkWriteCount": ""
    }
  }
]
```

**Notes:**
- The `metrics` object keys follow the engine metric names: besides `SourceReceivedCount` and `SinkWriteCount` it also contains the `SinkCommitted*`, `*Bytes`, `*Qps`, `IntermediateQueueSize`, `FlushSignal*` and `Table*` entries when the job exposes them.
- When the `page` parameter is supplied, the response is wrapped as `{"data": [...], "total": n}` (same as `/finished-jobs`); without paging the bare array above is returned.

</details>

------------------------------------------------------------------------------------------

### Get Running Jobs Summary

<details>
 <summary><code>GET</code> <code><b>/running-jobs/summary</b></code> <code>(Returns a lightweight running-job list without DAG or metrics.)</code></summary>

#### Parameters

| Query parameter | Required | Default | Description |
|-----------------|----------|---------|-------------|
| `full`          | no       | `false` | When set to `true`, the endpoint returns the same full job list as `/running-jobs` (including DAG and metrics) instead of the lightweight summary. |

#### Responses

```json
[
  {
    "jobId": "733584788375666689",
    "jobName": "rest_api_test",
    "jobStatus": "RUNNING",
    "createTime": "2024-08-01 12:00:00"
  }
]
```

**Notes:**
- This is a cheap variant of `/running-jobs` used by the Web UI: it returns only `jobId`, `jobName`, `jobStatus` and `createTime` per job and skips DAG and metrics decoding.
- Append `?full=true` to bypass the summary form and get the complete `/running-jobs` response.

</details>

------------------------------------------------------------------------------------------

### Returns Diagnostic Information For Pending Jobs

<details>
 <summary><code>GET</code> <code><b>/pending-jobs?jobId=123&limit=10</b></code> <code>(Inspect the pending queue, slot usage and blocking reasons.)</code></summary>

#### Parameters

> |   name   |   type   | data type | description                                                                 |
> |----------|----------|-----------|-----------------------------------------------------------------------------|
> | jobId    | optional | long      | If set, only returns the diagnostics for the specified job. When both `jobId` and `limit` are provided, `jobId` takes precedence and `limit` is ignored. |
> | limit    | optional | integer   | Limits the number of jobs returned. This parameter is ignored when `jobId` is provided. |
> | pretty   | optional | boolean   | When `true`, pretty-print JSON and format timestamp fields.                 |

#### Responses

```json
{
  "queueSummary": {
    "size": 2,
    "scheduleStrategy": "WAIT",
    "oldestEnqueueTimestamp": 1717500000000,
    "newestEnqueueTimestamp": 1717500005000,
    "lackingTaskGroups": 6
  },
  "clusterSnapshot": {
    "totalSlots": 8,
    "freeSlots": 1,
    "assignedSlots": 7,
    "workerCount": 2,
    "workers": [
      {
        "address": "10.0.0.8:5801",
        "tags": {
          "zone": "az1"
        },
        "totalSlots": 4,
        "freeSlots": 0,
        "usedSlots": 4,
        "dynamicSlot": false,
        "totalCpuCores": 8,
        "availableCpuCores": 2,
        "totalHeapMemoryBytes": 17179869184,
        "availableHeapMemoryBytes": 4294967296,
        "cpuUsage": 0.83,
        "memUsage": 0.64,
        "runningJobIds": [
          1001,
          1002
        ]
      }
    ]
  },
  "pendingJobs": [
    {
      "jobId": 1003,
      "jobName": "cdc_mysql_to_es",
      "pendingSourceState": "SUBMIT",
      "jobStatus": "PENDING",
      "enqueueTimestamp": 1717500000000,
      "checkTime": 1717500005000,
      "waitDurationMs": 5000,
      "checkCount": 3,
      "totalTaskGroups": 16,
      "allocatedTaskGroups": 10,
      "lackingTaskGroups": 6,
      "failureReason": "REQUEST_FAILED",
      "failureMessage": "NoEnoughResourceException: can't apply resource request",
      "tagFilter": {},
      "blockingJobIds": [
        1001
      ],
      "pipelines": [
        {
          "pipelineId": 1,
          "pipelineName": "Job job-name, Pipeline: [(1/2)]",
          "totalTaskGroups": 8,
          "allocatedTaskGroups": 5,
          "lackingTaskGroups": 3,
          "taskGroupDiagnostics": [
            {
              "taskGroupLocation": {
                "jobId": 1003,
                "pipelineId": 1,
                "taskGroupId": 1
              },
              "taskFullName": "Source[0]",
              "allocated": false,
              "failureReason": "REQUEST_FAILED",
              "failureMessage": "NoEnoughResourceException: slot not enough"
            }
          ]
        }
      ],
      "lackingTaskGroupDiagnostics": [
        {
          "taskGroupLocation": {
            "jobId": 1003,
            "pipelineId": 1,
            "taskGroupId": 1
          },
          "taskFullName": "Source[0]",
          "allocated": false,
          "failureReason": "REQUEST_FAILED",
          "failureMessage": "NoEnoughResourceException: slot not enough"
        }
      ]
    }
  ]
}
```

When `pretty=true`, the endpoint returns a pretty-printed JSON response and formats `oldestEnqueueTimestamp`, `newestEnqueueTimestamp`, `enqueueTimestamp`, and `checkTime` as `yyyy-MM-dd HH:mm:ss`.

This endpoint helps troubleshoot why jobs stay in `PENDING` by showing the pending queue order, aggregated resource view, and per task-group slot request failures (tag mismatch, worker busy, resource exhausted, etc.).

**Pending Jobs Response Fields**

- **queueSummary** – overview of the entire pending queue.
  - `size`: number of jobs currently pending.
  - `scheduleStrategy`: strategy in use (e.g. `WAIT`, `REJECT`) that dictates what happens when resources are insufficient.
  - `oldestEnqueueTimestamp` / `newestEnqueueTimestamp`: timestamps (ms) of the oldest/latest job in the queue.
  - `lackingTaskGroups`: total TaskGroup count still waiting for slots. **Note**: This value reflects only the jobs included in the current response (i.e., the subset limited by the `limit` parameter or filtered by `jobId`), not the entire pending queue. To view the complete statistics for all pending jobs, call this API without the `limit` parameter.
- **clusterSnapshot** – cluster resource snapshot (can be filtered by tags).
  - `totalSlots` / `assignedSlots` / `freeSlots`: total, allocated and remaining slots in the filtered view.
  - `workerCount`: number of workers that match the tag filters.
  - `workers[]`: per-worker details:
    - `address`: host:port of the worker.
    - `tags`: worker-level tags.
    - `totalSlots` / `freeSlots`: slot capacity and available slot count on that worker.
    - `dynamicSlot`: whether the worker uses dynamic slot allocation.
    - `cpuUsage` / `memUsage`: sampled system load (only present when `slot-allocate-strategy` is `SYSTEM_LOAD`).
    - `runningJobIds[]`: jobs currently occupying slots on that worker (helps identify blockers).
- **pendingJobs[]** – diagnostics for each pending job.
  - `jobId` / `jobName`: identifiers.
  - `pendingSourceState`: whether the job comes from a new submission (`SUBMIT`) or master switch restore (`RESTORE`).
  - `jobStatus`: status recorded in the physical plan (typically `PENDING`).
  - `enqueueTimestamp`: when the job entered the pending queue.
  - `checkTime`: timestamp of the latest diagnostic snapshot.
  - `waitDurationMs`: `checkTime - enqueueTimestamp`.
  - `checkCount`: how many times the scheduler has checked this job.
  - `totalTaskGroups` / `allocatedTaskGroups` / `lackingTaskGroups`: TaskGroup totals vs. assigned vs. lacking.
  - `failureReason` / `failureMessage`: classified cause (e.g. `RESOURCE_NOT_ENOUGH`, `REQUEST_FAILED`) plus raw message.
  - `tagFilter`: worker tag requirements declared by the job (if any).
  - `workerGroup`: worker group named by the job. It is only returned when worker groups are enabled. When the job lacks slots because its group has no candidate worker, `failureReason` is `NO_REGISTERED_WORKER_IN_GROUP` (no registered worker is a member of the group) or `NO_GROUP_MEMBER_MATCHES_TAG_FILTER` (members are registered, but none matches the job's `tag_filter`), and `blockingJobIds[]` only lists jobs that hold slots on the candidate workers of the job. While no job is placed with the worker groups, `failureReason` is `WORKER_GROUPS_UNREADABLE` or `WORKER_GROUPS_RECOVERING`, see [Recover Worker Groups](#recover-worker-groups).
  - `blockingJobIds[]`: other jobs that currently occupy the required slots.
  - `pipelines[]`: per-pipeline breakdown.
    - `pipelineId` / `pipelineName`.
    - `totalTaskGroups` / `allocatedTaskGroups` / `lackingTaskGroups`.
    - `taskGroupDiagnostics[]` (per TaskGroup slot request state):
      - `taskGroupLocation` (`jobId`, `pipelineId`, `taskGroupId`).
      - `taskFullName`: human-readable name (source/sink, etc.).
      - `allocated`: whether the slot request succeeded.
      - `failureReason` / `failureMessage`: task-level cause when allocation failed.
  - `lackingTaskGroupDiagnostics[]`: flattened list of `allocated=false` TaskGroups for quick review.

</details>

------------------------------------------------------------------------------------------

### Return Details Of A Job

<details>
 <summary><code>GET</code> <code><b>/job-info/:jobId</b></code> <code>(Return details of a job. )</code></summary>

#### Parameters

> | name  |   type   | data type | description |
> |-------|----------|-----------|-------------|
> | jobId | required | long      | job id      |

#### Responses

```json
{
  "jobId": "",
  "jobName": "",
  "jobStatus": "",
  "createTime": "",
  "startTime": "",
  "jobDag": {
    "jobId": "",
    "envOptions": [],
    "vertexInfoMap": [
      {
        "vertexId": 1,
        "type": "",
        "vertexName": "",
        "tablePaths": [
          ""
        ]
      }
    ],
    "pipelineEdges": {}
  },
  "metrics": {
    "IntermediateQueueSize": "",
    "SourceReceivedCount": "",
    "SourceReceivedQPS": "",
    "SourceReceivedBytes": "",
    "SourceReceivedBytesPerSeconds": "",
    "SinkWriteCount": "",
    "SinkWriteQPS": "",
    "SinkWriteBytes": "",
    "SinkWriteBytesPerSeconds": "",
    "SinkCommittedCount": "",
    "SinkCommittedQPS": "",
    "SinkCommittedBytes": "",
    "SinkCommittedBytesPerSeconds": "",
    "TableSourceReceivedCount": {},
    "TableSourceReceivedBytes": {},
    "TableSourceReceivedBytesPerSeconds": {},
    "TableSourceReceivedQPS": {},
    "TableSinkWriteCount": {},
    "TableSinkWriteQPS": {},
    "TableSinkWriteBytes": {},
    "TableSinkWriteBytesPerSeconds": {},
    "TableSinkCommittedCount": {},
    "TableSinkCommittedQPS": {},
    "TableSinkCommittedBytes": {},
    "TableSinkCommittedBytesPerSeconds": {}
  },
  "finishTime": "",
  "errorMsg": null,
  "envOptions": {
  },
  "pluginJarsUrls": [
  ],
  "isStartWithSavePoint": false,
  "diagnostics": {
    "jobId": "",
    "generatedAt": 1755000004000,
    "stateTimestamps": {
      "INITIALIZING": 1755000000000,
      "CREATED": 1755000000200,
      "SCHEDULED": 1755000001000,
      "RUNNING": 1755000003000
    },
    "pipelines": [
      {
        "pipelineId": 1,
        "pipelineStatus": "RUNNING",
        "restoreCount": 7,
        "maxRestoreCount": 100,
        "restoreCauses": [
          "restore 6: org.apache.seatunnel.common.exception.SeaTunnelRuntimeException: ErrorCode:[JDBC-05] ... Connection refused",
          "restore 7: org.apache.seatunnel.common.exception.SeaTunnelRuntimeException: ErrorCode:[JDBC-05] ... Connection refused"
        ],
        "stateTimestamps": {
          "INITIALIZING": 1755000000000,
          "CREATED": 1755000000200,
          "SCHEDULED": 1755000001100,
          "DEPLOYING": 1755000002000,
          "RUNNING": 1755000003500
        }
      }
    ],
    "totalPipelineRestoreCount": 7
  }
}
```

`jobId`, `jobName`, `jobStatus`, `createTime`, `startTime`, `jobDag`, `metrics` are returned for a job the
cluster knows. An unknown id returns the `found: false` response described below.
`envOptions`, `pluginJarsUrls`, `isStartWithSavePoint` will return when job is running.
`finishTime`, `errorMsg` will return when job is finished.
`diagnostics` will return when the job is running and its diagnostics can be read from the master
node. It is auxiliary information: if it can not be obtained, the field is omitted instead of
failing the request. Only this endpoint returns it; `/running-jobs` does not, because collecting it
for every running job would cost one more round trip to the master per job.

`diagnostics` is read from the master's in-memory job state, so like `restoreCount` it describes
this master's view of the job rather than its whole history. After a master switch the restore
counters and `restoreCauses` start again from the recovered job, and causes recorded by the
previous master are not carried over.

#### Metrics field description

| Field | Description |
| --- | --- |
| IntermediateQueueSize | Size of intermediate queue between operators |
| SourceReceivedCount | Total rows received from sources |
| SourceReceivedQPS | Source receive rate (rows/s) |
| SourceReceivedBytes | Total bytes received from sources |
| SourceReceivedBytesPerSeconds | Source receive rate (bytes/s) |
| SinkWriteCount | Sink write attempts (rows) |
| SinkWriteQPS | Sink write attempt rate (rows/s) |
| SinkWriteBytes | Sink write attempts (bytes) |
| SinkWriteBytesPerSeconds | Sink write attempt rate (bytes/s) |
| SinkCommittedCount | Sink committed rows after checkpoint succeeds |
| SinkCommittedQPS | Sink committed rate (rows/s) |
| SinkCommittedBytes | Sink committed bytes after checkpoint succeeds |
| SinkCommittedBytesPerSeconds | Sink committed rate (bytes/s) |
| TableSourceReceived* | Per-table source metrics, key format `TableSourceReceivedXXX#<table>` |
| TableSinkWrite* | Per-table sink write attempts, key format `TableSinkWriteXXX#<table>` |
| TableSinkCommitted* | Per-table sink committed metrics, key format `TableSinkCommittedXXX#<table>` |

#### Diagnostics field description

| Field | Description |
| --- | --- |
| generatedAt | Epoch millis when this diagnostics block was collected |
| stateTimestamps | Epoch millis when the job entered each state. States never entered are omitted. A pipeline restart does not change the job state, so this alone does not show restarts |
| pipelines[].pipelineId | Pipeline id inside the job |
| pipelines[].pipelineStatus | Current pipeline state |
| pipelines[].restoreCount | How many times this pipeline has been restored since the job was submitted. A value that keeps growing while `jobStatus` stays `RUNNING` is a crash loop |
| pipelines[].maxRestoreCount | Restore limit of this pipeline, from the `job.retry.times` env option |
| pipelines[].restoreCauses | Why earlier runs of this pipeline ended, oldest first, one entry per restore. The engine keeps only the current attempt's error, so without this a crash loop can be detected from `restoreCount` but not explained. Each entry is truncated, and the list is capped at the last 16 restores. A restore with no recorded error is still listed, because "restarted for an unknown reason" is a different state from "restarted because the sink refused the connection" |
| pipelines[].stateTimestamps | Epoch millis when the pipeline entered each state. After a restore, the timestamps of the new attempt overwrite the previous ones |
| totalPipelineRestoreCount | Sum of `restoreCount` over all pipelines of the job |

An unknown id is still an HTTP 200 response. It contains the requested id and an explicit
`found: false` marker:

```json
{
  "jobId" : "733584788375093248",
  "found" : false
}
```

`found: false` means the cluster has no retained record for the id: the id may be wrong, or the
job may have expired from the finished-job history. Successful payloads keep their existing shape
and do not contain `found`. Older engines return only `jobId` for an unknown id; clients should
treat a missing `jobStatus` as the compatibility fallback.

</details>

------------------------------------------------------------------------------------------

### Return Details Of A Job

This API has been deprecated, please use /job-info/:jobId instead

<details>
 <summary><code>GET</code> <code><b>/running-job/:jobId</b></code> <code>(Return details of a job. )</code></summary>

#### Parameters

> | name  |   type   | data type | description |
> |-------|----------|-----------|-------------|
> | jobId | required | long      | job id      |

#### Responses

```json
{
  "jobId": "",
  "jobName": "",
  "jobStatus": "",
  "createTime": "",
  "startTime": "",
  "jobDag": {
    "jobId": "",
    "envOptions": [],
    "vertexInfoMap": [
      {
        "vertexId": 1,
        "type": "",
        "vertexName": "",
        "tablePaths": [
          ""
        ]
      }
    ],
    "pipelineEdges": {}
  },
  "metrics": {
    "IntermediateQueueSize": "",
    "SourceReceivedCount": "",
    "SourceReceivedQPS": "",
    "SourceReceivedBytes": "",
    "SourceReceivedBytesPerSeconds": "",
    "SinkWriteCount": "",
    "SinkWriteQPS": "",
    "SinkWriteBytes": "",
    "SinkWriteBytesPerSeconds": "",
    "SinkCommittedCount": "",
    "SinkCommittedQPS": "",
    "SinkCommittedBytes": "",
    "SinkCommittedBytesPerSeconds": "",
    "TableSourceReceivedCount": {},
    "TableSourceReceivedBytes": {},
    "TableSourceReceivedBytesPerSeconds": {},
    "TableSourceReceivedQPS": {},
    "TableSinkWriteCount": {},
    "TableSinkWriteQPS": {},
    "TableSinkWriteBytes": {},
    "TableSinkWriteBytesPerSeconds": {},
    "TableSinkCommittedCount": {},
    "TableSinkCommittedQPS": {},
    "TableSinkCommittedBytes": {},
    "TableSinkCommittedBytesPerSeconds": {}
  },
  "finishTime": "",
  "errorMsg": null,
  "envOptions": {
  },
  "pluginJarsUrls": [
  ],
  "isStartWithSavePoint": false
}
```

`jobId`, `jobName`, `jobStatus`, `createTime`, `startTime`, `jobDag`, `metrics` are returned for a job the cluster knows; an unknown id returns the `found: false` response below.
`envOptions`, `pluginJarsUrls`, `isStartWithSavePoint` will return when job is running.
`finishTime`, `errorMsg` will return when job is finished.

An unknown id is still an HTTP 200 response with `found: false`:

```json
{
  "jobId" : "<id>",
  "found" : false
}
```

See the `/job-info/:jobId` section in [REST API V2](rest-api-v2.md) for details and the
older-server fallback.

</details>

------------------------------------------------------------------------------------------

### Query Finished Jobs Info

<details>
 <summary><code>GET</code> <code><b>/finished-jobs/:state?page=1&rows=10</b></code> <code>(Query finished Jobs Info.)</code></summary>

#### Parameters

> | name  |   type   | data type | description                                                                       |
> |-------|----------|-----------|-----------------------------------------------------------------------------------|
> | state | optional | string    | finished job status. `FINISHED`,`CANCELED`,`FAILED`,`SAVEPOINT_DONE`,`UNKNOWABLE` |
> | page  | optional | int       | page number. Must be an integer greater than 0.                                   |
> | rows  | optional | int       | page size, defaults to 10. Must be an integer greater than 0.                     |

When `page` is supplied, the response is wrapped as `{"data": [...], "total": n}`, where `total`
is the number of jobs matching `state` before the page is applied. When it is omitted, the bare
array is returned.

A `page` or `rows` value that is not an integer, or is not greater than 0, returns `400`. A page
starting beyond the end of the result set also returns `400`, while a page starting exactly at
`total` returns an empty page.

#### Responses

```json
[
  {
    "jobId": "",
    "jobName": "",
    "jobStatus": "",
    "errorMsg": null,
    "createTime": "",
    "startTime": "",
    "finishTime": "",
    "jobDag": {
      "jobId": "",
      "envOptions": [],
      "vertexInfoMap": [
        {
          "vertexId": 1,
          "type": "",
          "vertexName": "",
          "tablePaths": [
            ""
          ]
        }
      ],
      "pipelineEdges": {}
    },
    "pluginJarsUrls": [
    ],
    "metrics": {
      "SourceReceivedCount": "",
      "SinkWriteCount": ""
    }
  }
]
```

</details>

------------------------------------------------------------------------------------------

### Returns System Monitoring Information

<details>
 <summary><code>GET</code> <code><b>/system-monitoring-information</b></code> <code>(Returns system monitoring information.)</code></summary>

#### Parameters

#### Responses

```json
[
  {
    "uuid":"4f1c8c53-8d9f-4f5c-b9cc-278f3bbd2d2a",
    "localMember":true,
    "tags":{"node":"worker-1"},
    "processors":"8",
    "physical.memory.total":"16.0G",
    "physical.memory.free":"16.3M",
    "swap.space.total":"0",
    "swap.space.free":"0",
    "heap.memory.used":"135.7M",
    "heap.memory.free":"440.8M",
    "heap.memory.total":"576.5M",
    "heap.memory.max":"3.6G",
    "heap.memory.used/total":"23.54%",
    "heap.memory.used/max":"3.73%",
    "minor.gc.count":"6",
    "minor.gc.time":"110ms",
    "major.gc.count":"2",
    "major.gc.time":"73ms",
    "load.process":"24.78%",
    "load.system":"60.00%",
    "load.systemAverage":"2.07",
    "thread.count":"117",
    "thread.peakCount":"118",
    "cluster.timeDiff":"0",
    "event.q.size":"0",
    "executor.q.async.size":"0",
    "executor.q.client.size":"0",
    "executor.q.client.query.size":"0",
    "executor.q.client.blocking.size":"0",
    "executor.q.query.size":"0",
    "executor.q.scheduled.size":"0",
    "executor.q.io.size":"0",
    "executor.q.system.size":"0",
    "executor.q.operations.size":"0",
    "executor.q.priorityOperation.size":"0",
    "operations.completed.count":"10",
    "executor.q.mapLoad.size":"0",
    "executor.q.mapLoadAllKeys.size":"0",
    "executor.q.cluster.size":"0",
    "executor.q.response.size":"0",
    "operations.running.count":"0",
    "operations.pending.invocations.percentage":"0.00%",
    "operations.pending.invocations.count":"0",
    "proxy.count":"8",
    "clientEndpoint.count":"0",
    "connection.active.count":"2",
    "client.connection.count":"0",
    "connection.count":"0"
  }
]
```

Each member is asked in parallel and awaited against one shared deadline (`seatunnel.engine.health-metrics-timeout-seconds`, default `3` seconds). Every known member entry includes `uuid`, `localMember`, and its current string-valued `tags`, including entries with an `error` marker. A timeout entry also includes `host`, `port`, and `error: "timeout"`; dispatch and response failures carry the corresponding `error` marker. Tags are visible to anyone who can read this endpoint, including the member listener when enabled. Use tags only for non-secret scheduling metadata; never put credentials or tokens in them.


</details>

------------------------------------------------------------------------------------------

### Submit A Job

<details>
<summary><code>POST</code> <code><b>/submit-job</b></code> <code>(Returns jobId and jobName if job submitted successfully.)</code></summary>

#### Parameters

> | name                 |   type   | data type | description                                              |
> |----------------------|----------|-----------|----------------------------------------------------------|
> | jobId                | optional | string    | job id                                                   |
> | jobName              | optional | string    | job name                                                 |
> | isStartWithSavePoint | optional | string    | if job is started with save point                        |
> | restoreMode          | optional | string    | Restore source for job recovery: `CHECKPOINT` or `SAVEPOINT`. See [Job Recovery and Restart](rest-api-job-lifecycle.md#6-job-recovery-and-restart). |
> | restoreSourceJobId   | optional | string    | ID of the job to restore. Required for `CHECKPOINT`. In `SAVEPOINT` mode, the server uses `jobId` if this parameter is omitted. |
> | format               | optional | string    | config format, support json, hocon and sql, default json |

**Note:** The dry-run feature is intentionally not supported via the REST API. It is exclusively available through the SeaTunnel CLI.

#### Body

You can choose json, hocon or sql to pass request body.
For JSON submissions, every key is parsed as a SeaTunnel config path expression: `a->b` creates nested config, while a dot such as in `job.mode` is not a path separator. Keys whose path expression cannot be parsed (for example regex field names such as `^t_nova_.*$`, or keys containing reserved characters such as `$`, `:` or `${...}`) are kept as literal keys instead of failing the request. Parsable keys keep the existing semantics: quotes are removed and surrounding unquoted whitespace is trimmed. The same rule applies to batch submissions.
For HOCON submissions the body is parsed by the HOCON parser first, so a key containing a reserved character must be quoted in the body: write `"$systemId" = "string"` instead of `$systemId = "string"`. Quoting a key in HOCON does not override the path semantics used during decryption. Keys rejected by the path parser are kept literal; valid expressions such as `a->b` are parsed as paths.
The json format example:
``` json
{
    "env": {
        "job.mode": "batch"
    },
    "source": [
        {
            "plugin_name": "FakeSource",
            "plugin_output": "fake",
            "row.num": 100,
            "schema": {
                "fields": {
                    "name": "string",
                    "age": "int",
                    "card": "int"
                }
            }
        }
    ],
    "transform": [
    ],
    "sink": [
        {
            "plugin_name": "Console",
            "plugin_input": ["fake"]
        }
    ]
}
```
The hocon format example:
``` hocon
env {
  job.mode = "batch"
}

source {
  FakeSource {
    plugin_output = "fake"
    row.num = 100
    schema = {
      fields {
        name = "string"
        age = "int"
        card = "int"
      }
    }
  }
}

transform {
}

sink {
  Console {
    plugin_input = "fake"
  }
}

```

The SQL format example:
```sql
/* config
env {
  parallelism = 2
  job.mode = "BATCH"
}
*/

CREATE TABLE fake_source (
    id INT,
    name STRING,
    age INT
) WITH (
    'connector' = 'FakeSource',
    'rows' = '[
        { fields = [1, "Alice", 25], kind = INSERT },
        { fields = [2, "Bob", 30], kind = INSERT }
    ]',
    'schema' = '{
        fields {
            id = "int",
            name = "string",
            age = "int"
        }
    }',
    'type' = 'source'
);

CREATE TABLE console_sink (
    id INT,
    name STRING,
    age INT
) WITH (
    'connector' = 'Console',
    'type' = 'sink'
);

INSERT INTO console_sink SELECT * FROM fake_source;
```

#### Responses

```json
{
    "jobId": "733584788375666689",
    "jobName": "rest_api_test"
}
```

</details>

------------------------------------------------------------------------------------------

### Submit A Job By Upload Config File

<details>
<summary><code>POST</code> <code><b>/submit-job/upload</b></code> <code>(Returns jobId and jobName if job submitted successfully.)</code></summary>

#### Parameters

> | name                 |   type   | data type |            description            |
> |----------------------|----------|-----------|-----------------------------------|
> | jobId                | optional | string    | job id                            |
> | jobName              | optional | string    | job name                          |
> | isStartWithSavePoint | optional | string    | if job is started with save point |
> | restoreMode          | optional | string    | Restore source for job recovery: `CHECKPOINT` or `SAVEPOINT`. See [Job Recovery and Restart](rest-api-job-lifecycle.md#6-job-recovery-and-restart). |
> | restoreSourceJobId   | optional | string    | ID of the job to restore. Required for `CHECKPOINT`. In `SAVEPOINT` mode, the server uses `jobId` if this parameter is omitted. |

#### Request Body
The name of the uploaded file key is config_file, and supports the following formats:
- `.json` files: parsed in JSON format
- `.conf` or `.config` files: parsed in HOCON format
- `.sql` files: parsed in SQL format, supports CREATE TABLE and INSERT INTO syntax

The upload is limited to `seatunnel.engine.http.upload-max-file-size-mb` (10 MB by default) per
file and `upload-max-request-size-mb` (10 MB by default) per request. A larger upload is rejected
before the config is parsed.

curl Example :
```bash
# Upload HOCON config file
curl --location 'http://127.0.0.1:8080/submit-job/upload' --form 'config_file=@"/temp/fake_to_console.conf"'

# Upload SQL config file
curl --location 'http://127.0.0.1:8080/submit-job/upload' --form 'config_file=@"/temp/job.sql"'

# Upload a config file and restore from the latest checkpoint of a previous job
curl --location 'http://127.0.0.1:8080/submit-job/upload?restoreMode=CHECKPOINT&restoreSourceJobId=733584788375666689' --form 'config_file=@"/temp/fake_to_console.conf"'
```
#### Responses

```json
{
    "jobId": "733584788375666689",
    "jobName": "SeaTunnel_Job"
}
```

</details>

------------------------------------------------------------------------------------------

### Batch Submit Jobs

<details>
<summary><code>POST</code> <code><b>/submit-jobs</b></code> <code>(Returns jobId and jobName if the job is successfully submitted.)</code></summary>

#### Parameters (add in the `params` field in the request body)

> |    Parameter Name     |   Required   |  Type   |              Description              |
> |----------------------|--------------|---------|---------------------------------------|
> | jobId                | optional     | string  | job id                                |
> | jobName              | optional     | string  | job name                              |
> | isStartWithSavePoint | optional     | string  | if the job is started with save point |
> | restoreMode          | optional     | string  | `NONE`, `SAVEPOINT`, or `CHECKPOINT`   |
> | restoreSourceJobId   | conditional  | string  | numeric source job ID; required for `CHECKPOINT`, or use `jobId` for `SAVEPOINT` |

The server preflights job IDs, restore parameters and source status, dry-run and legacy savepoint requirements, and config decryption for the whole batch before submitting any job. A failure in this preflight leaves all jobs unsubmitted. Submission itself is not transactional: a later config or runtime failure may leave earlier jobs running. A source-status lookup failure returns `500` with a retry message; an active restore source returns `400`.

#### Request Body

```json
[
  {
    "params":{
      "jobId":"123456",
      "jobName":"SeaTunnel-01"
    },
    "env": {
      "job.mode": "batch"
    },
    "source": [
      {
        "plugin_name": "FakeSource",
        "plugin_output": "fake",
        "row.num": 1000,
        "schema": {
          "fields": {
            "name": "string",
            "age": "int",
            "card": "int"
          }
        }
      }
    ],
    "transform": [
    ],
    "sink": [
      {
        "plugin_name": "Console",
        "plugin_input": ["fake"]
      }
    ]
  },
  {
    "params":{
      "jobId":"1234567",
      "jobName":"SeaTunnel-02"
    },
    "env": {
      "job.mode": "batch"
    },
    "source": [
      {
        "plugin_name": "FakeSource",
        "plugin_output": "fake",
        "row.num": 1000,
        "schema": {
          "fields": {
            "name": "string",
            "age": "int",
            "card": "int"
          }
        }
      }
    ],
    "transform": [
    ],
    "sink": [
      {
        "plugin_name": "Console",
        "plugin_input": ["fake"]
      }
    ]
  }
]
```

#### Response

```json
[
  {
    "jobId": "123456",
    "jobName": "SeaTunnel-01"
  },{
    "jobId": "1234567",
    "jobName": "SeaTunnel-02"
  }
]
```

</details>

------------------------------------------------------------------------------------------

### Stop A Job

<details>
<summary><code>POST</code> <code><b>/stop-job</b></code> <code>(Returns jobId if job stopped successfully.)</code></summary>

#### Parameters

> | name                | required | data type | description                                                      |
> |---------------------|----------|-----------|------------------------------------------------------------------|
> | jobId               | yes      | long      | job id                                                           |
> | isStopWithSavePoint | no       | boolean   | If the job is stopped with a savepoint.                          |
> | force               | no       | boolean   | If true, the job is force-stopped (ignores isStopWithSavePoint). |


#### Body

```json
{
  "jobId": 733584788375666689,
  "isStopWithSavePoint": false,
  "force": false
}
```

#### Responses

```json
{
"jobId": "733584788375666689"
}
```

**Notes:**
- If the job status is `DOING_SAVEPOINT` and the savepoint does not complete successfully, a forced stop (When the `force` option is enabled) will set the job status to `CANCELED`.
- A forced stop may leave checkpoint data incomplete or in an inconsistent state. It should be used only for exceptional or abnormal situations.

</details>

------------------------------------------------------------------------------------------
### Batch Stop Jobs

<details>
<summary><code>POST</code> <code><b>/stop-jobs</b></code> <code>(Returns jobId if the job is successfully stopped.)</code></summary>

#### Request Body

```json
[
  {
    "jobId": 881432421482889220,
    "isStopWithSavePoint": false,
    "force": false
  },
  {
    "jobId": 881432456517910529,
    "isStopWithSavePoint": false,
    "force": false
  }
]
```

#### Response

```json
[
  {
    "jobId": 881432421482889220
  },
  {
    "jobId": 881432456517910529
  }
]
```

</details>

------------------------------------------------------------------------------------------
### Encrypt Config

<details>
<summary><code>POST</code> <code><b>/encrypt-config</b></code> <code>(Returns the encrypted config if config is encrypted successfully.)</code></summary>
For more information about customize encryption, please refer to the documentation [config-encryption-decryption](../../introduction/configuration/config-encryption-decryption.md).

#### Body

```json
{
    "env": {
        "parallelism": 1,
        "shade.identifier":"base64"
    },
    "source": [
        {
            "plugin_name": "MySQL-CDC",
            "schema" : {
                "fields": {
                    "name": "string",
                    "age": "int"
                }
            },
            "plugin_output": "fake",
            "parallelism": 1,
            "hostname": "127.0.0.1",
            "username": "seatunnel",
            "password": "seatunnel_password",
            "table-name": "inventory_vwyw0n"
        }
    ],
    "transform": [
    ],
    "sink": [
        {
            "plugin_name": "Clickhouse",
            "host": "localhost:8123",
            "database": "default",
            "table": "fake_all",
            "username": "seatunnel",
            "password": "seatunnel_password"
        }
    ]
}
```

#### Responses

```json
{
    "env": {
        "parallelism": 1,
        "shade.identifier": "base64"
    },
    "source": [
        {
            "plugin_name": "MySQL-CDC",
            "schema": {
                "fields": {
                    "name": "string",
                    "age": "int"
                }
            },
            "plugin_output": "fake",
            "parallelism": 1,
            "hostname": "127.0.0.1",
            "username": "c2VhdHVubmVs",
            "password": "c2VhdHVubmVsX3Bhc3N3b3Jk",
            "table-name": "inventory_vwyw0n"
        }
    ],
    "transform": [],
    "sink": [
        {
            "plugin_name": "Clickhouse",
            "host": "localhost:8123",
            "database": "default",
            "table": "fake_all",
            "username": "c2VhdHVubmVs",
            "password": "c2VhdHVubmVsX3Bhc3N3b3Jk"
        }
    ]
}
```

</details>


------------------------------------------------------------------------------------------

### Update the tags of running node

<details><summary><code>POST</code><code><b>/update-tags</b></code><code>Updates the tags of the current REST node with the legacy flat-map request body</code><code>(If the update is successful, return a success message)</code></summary>


#### update node tags
##### Body
`/update-tags` keeps the legacy flat `Map` contract: every top-level key is a tag name and every value is that tag's value. String values are recommended; for compatibility, the server converts non-string values to strings (and null to an empty string) rather than rejecting them. Nested objects are converted using Java's map representation, not retained as objects. No key is reserved, so a key literally named `uuid` or `tags` is stored as an ordinary tag instead of being read as a target member or a nested tag map. The request always applies to the REST node that serves it; to target a specific node, send the request to that node's own REST address.

The legacy endpoint also remains available on the Hazelcast member REST listener, which does not inherit Jetty Basic Auth or mutual TLS. Restrict member-port access to trusted clients. Tag updates replace the entire map; concurrent edits may be overwritten.

```json
{
  "tag1": "dev_1",
  "tag2": "dev_2"
}
```
##### Responses

```json
{
  "status": "success",
  "message": "update node tags done."
}
```
#### remove node tags
##### Body
An empty flat `Map` clears every tag of the current REST node:

```json
{}
```
##### Responses

```json
{
  "status": "success",
  "message": "update node tags done."
}
```

#### Request parameter exception
- If the parameter body is empty

##### Responses

```json
{
    "status": "fail",
    "message": "Request body is empty."
}
```
- If the parameter is not a `Map` object
##### Responses

```json
{
  "status": "fail",
  "message": "Invalid JSON format in request body."
}
```
</details>

### Update Local Member Tags

<details><summary><code>POST</code><code><b>/update-local-member-tags</b></code><code>Updates the tags of the REST node serving the request after validating the target member UUID</code><code>(If the update is successful, return a success message)</code></summary>

This is the endpoint the Web UI Workers page uses. It is additive: `/update-tags` and its flat-map contract are unchanged.

#### Authentication

`/update-local-member-tags` is available only on the Jetty HTTP listener and uses its configured Basic Auth and mutual TLS settings. It is not available on the Hazelcast member REST listener. The legacy `/update-tags` route remains available there; restrict member-port access to trusted clients.

#### Body

| Field  | Required | Type   | Description                                                                                                                                                                 |
|--------|----------|--------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `uuid` | yes      | string | Member UUID of the node that must serve this request. Read it from `/system-monitoring-information`, whose entries carry `uuid` and `localMember` for every cluster member. |
| `tags` | yes      | object | Tag name to string value map that replaces the node's current tags. An empty object clears all tags. Non-string values are rejected.                                        |

This is a whole-map, last-write-wins replacement. Re-read the member's current tags before editing; another writer's changes since that read may be overwritten.

```json
{
  "uuid": "4f1c8c53-8d9f-4f5c-b9cc-278f3bbd2d2a",
  "tags": {
    "tag1": "dev_1",
    "tag2": "dev_2"
  }
}
```

Clear every tag of the node:

```json
{
  "uuid": "4f1c8c53-8d9f-4f5c-b9cc-278f3bbd2d2a",
  "tags": {}
}
```

#### Responses

```json
{
  "status": "success",
  "message": "update node tags done."
}
```

#### Request parameter exception

Each error is returned with HTTP status `400`. The shared REST exception filter prefixes `message` with the exception class name, so the exact text is `IllegalArgumentException: <explanation>`.

| Condition                                                          | `message`                                                       |
|--------------------------------------------------------------------|-----------------------------------------------------------------|
| The request body is empty                                          | `IllegalArgumentException: Request body is empty.`                                        |
| The request body is not a JSON object                              | `IllegalArgumentException: Invalid JSON format in request body.`                          |
| `uuid` is missing or does not match the node serving the request   | `IllegalArgumentException: Target member uuid must match the REST node serving this request.` |
| `tags` is missing or is not a JSON object                          | `IllegalArgumentException: The tags field must be an object.`                             |
| Any value inside `tags` is not a string                             | `IllegalArgumentException: Tag values must be strings.`                                    |

```json
{
  "status": "fail",
  "message": "IllegalArgumentException: Target member uuid must match the REST node serving this request."
}
```

#### Limitation

The UUID check is local to the node serving the request. When the REST address is a load balancer or reverse proxy that fronts several masters, only the member that happens to serve the request can be updated, and requests for every other member are rejected with the UUID mismatch error. Send the request to the target member's own REST address instead.
</details>

------------------------------------------------------------------------------------------

### Get Logs from All Nodes

<details>
 <summary><code>GET</code> <code><b>/logs/:jobId</b></code> <code>(Returns a list of logs.)</code></summary>

#### Request Parameters

> |    Parameter Name     |   Required   |  Type   |            Description            |
> |-----------------------|--------------|---------|------------------------------------|
> | jobId                 |   optional   | string  | job id, appended as the path segment `/logs/{jobId}` |

If `jobId` is omitted, the request will return logs from all nodes. Otherwise, it will return the list of logs for the specified `jobId` from all nodes.

#### Response

Returns a list of logs from the requested nodes along with their content.

#### Return List of All Log Files

If you want to view the log list first, you can retrieve it via a `GET` request: `http://localhost:8080/logs?format=json`

```json
[
  {
    "node": "localhost:8080",
    "logLink": "http://localhost:8080/logs/job-899485770241277953.log",
    "logName": "job-899485770241277953.log"
  },
  {
    "node": "localhost:8080",
    "logLink": "http://localhost:8080/logs/job-899470314109468673.log",
    "logName": "job-899470314109468673.log"
  }
]
```

Supported formats are `json` and `html`, with `html` as the default.

<a id="log-response-size-limit"></a>

#### Response Size Limit

The limit applies only to file-content responses, not log listings. Files are decoded as UTF-8,
including active logs and rotated files such as `seatunnel.log.*`. If your logging layout uses a
different platform charset, configure its `layout.charset` as `UTF-8`. The shipped Log4j2 example
rolls files at 100 MB, so the default 64 MB response cap can truncate even a rotated file.
The notice is additional to the capped file content.

Reading a log file returns at most `seatunnel.engine.http.log-response-max-size-mb` of content
(64 MB by default). A log file larger than that is represented by its last
`log-response-max-size-mb` of content, because for a job that has been running for a long time the
end of the log is the part that explains what happened.

A truncated response opens with a line naming the actual retained bytes and the file size captured
at the start of the same read, so that a partial log
is not mistaken for a complete one:

```
[SeaTunnel] Log truncated: returning 67108792 bytes from the tail of 3435973836 bytes (file size at read start). A partial first line is omitted when possible; an oversized single line returns a UTF-8-safe partial tail. Raise seatunnel.engine.http.log-response-max-size-mb, or set it to 0 for no limit, to return more.
```

The content itself starts at the first complete line after the cut, so the response is slightly
smaller than the limit. When a single line is longer than the limit there is no line boundary to
align to and the content starts at the first whole character instead.

Set the option to `0` to restore unlimited reads - be aware that a single request for a
multi-gigabyte log file then has to fit in the node's heap.

#### Examples

Retrieve logs for `jobId` `733584788375666689` across all nodes: `http://localhost:8080/logs/733584788375666689`
Retrieve the list of logs from all nodes: `http://localhost:8080/logs`
Retrieve the list of logs in JSON format: `http://localhost:8080/logs?format=json`
Retrieve the content of a specific log file: `http://localhost:8080/logs/job-898380162133917698.log`

</details>

### Get Log Content from a Single Node

<details>
 <summary><code>GET</code> <code><b>/log</b></code> <code>(Returns a list of logs.)</code></summary>

#### Response

Returns a list of logs from the requested node.

#### Examples

To get a list of logs from the current node: `http://localhost:8080/log`
To get the content of a log file: `http://localhost:8080/log/job-898380162133917698.log`

Log content is limited by `seatunnel.engine.http.log-response-max-size-mb` in the same way as the
all-node endpoint above.

</details>

------------------------------------------------------------------------------------------

### Read And Change Log Levels

A log level changed through these endpoints is a runtime override: it takes effect immediately, is
node local, and is lost when the node restarts. Levels that should survive a restart belong in
`config/log4j2.properties`, see [Logging](logging.md).

The root logger is addressed as `root`.

<details>
 <summary><code>GET</code> <code><b>/loggers</b></code> <code>(Returns the loggers of the running configuration.)</code></summary>

#### Query Parameters

> |  Parameter Name  |   Required   |  Type   |                                  Description                                   |
> |------------------|--------------|---------|--------------------------------------------------------------------------------|
> | scope            |   optional   | string  | `node` (default) answers for the node that serves the request, `cluster` asks every member |

#### Response

```json
{
  "node": "localhost:8080",
  "loggers": [
    {
      "name": "root",
      "level": "INFO",
      "origin": "file"
    },
    {
      "name": "org.apache.seatunnel.connectors.seatunnel.jdbc",
      "level": "DEBUG",
      "origin": "runtime-override",
      "fileLevel": "INFO"
    }
  ]
}
```

`origin` tells where the current level comes from: `file` for the level of the log4j2 configuration
file, `runtime-override` for a level that was set through one of the log level endpoints. `fileLevel`
is only present when an overridden logger is configured in the file as well, and reports the level a
`DELETE` puts back.

With `?scope=cluster` the answer is one entry per member:

```json
{
  "scope": "cluster",
  "status": "SUCCESS",
  "nodes": [
    {
      "node": "localhost:8080",
      "loggers": [
        {
          "name": "root",
          "level": "INFO",
          "origin": "file"
        }
      ]
    }
  ]
}
```

`status` is `SUCCESS` when every member answered, `PARTIAL_FAILURE` when some did not, and `FAILURE`
when none did; the member that failed carries its own `status` and `error`. A cluster request reaches
every member on its actual bound REST HTTP port, including members that selected a different
port through `enable-dynamic-port`. Each member must have HTTP enabled and be reachable.

</details>

<details>
 <summary><code>GET</code> <code><b>/loggers/:name</b></code> <code>(Returns the effective level of one logger.)</code></summary>

#### Response

The level is resolved through the closest configured ancestor, so a logger that is not configured
itself can be asked about as well.

```json
{
  "name": "org.apache.seatunnel.connectors.seatunnel.jdbc",
  "level": "INFO",
  "origin": "file",
  "node": "localhost:8080"
}
```

</details>

<details>
 <summary><code>POST</code> <code><b>/loggers/:name</b></code> <code>(Overrides the level of one logger.)</code></summary>

#### Query Parameters

> |  Parameter Name  |   Required   |  Type   |                                  Description                                   |
> |------------------|--------------|---------|--------------------------------------------------------------------------------|
> | level            |   optional   | string  | `OFF`, `FATAL`, `ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE` or `ALL`, any letter case; may also be sent in the body |
> | scope            |   optional   | string  | `node` (default) changes the node that serves the request, `cluster` changes every member |

#### Body

```json
{
  "level": "DEBUG"
}
```

#### Response

```json
{
  "name": "org.apache.seatunnel.connectors.seatunnel.jdbc",
  "level": "DEBUG",
  "origin": "runtime-override",
  "node": "localhost:8080",
  "previousLevel": "INFO",
  "status": "SUCCESS"
}
```

An unknown level is rejected with `400` and the list of valid levels instead of being reported as
applied. Every change is written to the node log as a single `INFO` line with the logger, the old and
the new level, the scope and the address of the caller.

#### Examples

Raise the JDBC connector to `DEBUG` on one node:
`curl -X POST 'http://localhost:8080/loggers/org.apache.seatunnel.connectors.seatunnel.jdbc?level=DEBUG'`

Raise it on every member of the cluster:
`curl -X POST 'http://localhost:8080/loggers/org.apache.seatunnel.connectors.seatunnel.jdbc?level=DEBUG&scope=cluster'`

</details>

<details>
 <summary><code>DELETE</code> <code><b>/loggers/:name</b></code> <code>(Reverts a runtime override.)</code></summary>

#### Query Parameters

> |  Parameter Name  |   Required   |  Type   |                                  Description                                   |
> |------------------|--------------|---------|--------------------------------------------------------------------------------|
> | scope            |   optional   | string  | `node` (default) reverts the node that serves the request, `cluster` reverts every member |

#### Response

The logger goes back to the level it had before its first override, which is the level of the
configuration file, or the level inherited from its parent when the file does not configure it.

```json
{
  "name": "org.apache.seatunnel.connectors.seatunnel.jdbc",
  "level": "INFO",
  "origin": "file",
  "node": "localhost:8080",
  "previousLevel": "DEBUG",
  "status": "SUCCESS"
}
```

`status` is `NO_OVERRIDE` when the logger was never overridden through an endpoint; nothing is
changed in that case.

</details>

### Get Node Metrics

<details>
 <summary>
    <code>GET</code> <code><b>/metrics</b></code>  
    <code>GET</code> <code><b>/openmetrics</b></code>
</summary>

To get the metrics, you need to open `Telemetry` first, or you will get an empty response.  

More information about `Telemetry` can be found in the [Telemetry](telemetry.md) documentation.

</details>

### Get HTTP Service Status

<details>
 <summary><code>GET</code> <code><b>/http-service/status</b></code> <code>(Return HTTP service runtime status.)</code></summary>

#### Response

Returns the HTTP service switches, configured ports, effective connector ports, context path, and authentication mode for the current node.
Sensitive values such as passwords, user names, and keystore or truststore paths are never returned.
The endpoint is registered on the same servlet context as every other REST endpoint, so it is protected by the same basic authentication and mutual TLS configuration.

| Field                 | Type    | Description                                                                                                                                                      |
|-----------------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `httpEnabled`         | boolean | Whether the REST service is enabled on this node (`http.enable-http`).                                                                                           |
| `httpsEnabled`        | boolean | Whether HTTPS is enabled on this node (`http.enable-https`).                                                                                                     |
| `contextPath`         | string  | Context path the REST endpoints are served under; `/` when none is configured.                                                                                   |
| `configuredHttpPort`  | number  | HTTP port from the configuration (`http.port`, default `8080`).                                                                                                  |
| `configuredHttpsPort` | number  | HTTPS port from the configuration (`http.https-port`, default `8443`).                                                                                           |
| `httpPort`            | number  | Port the active HTTP connector is bound to. It differs from `configuredHttpPort` when dynamic ports are enabled; it equals the configured port when no HTTP connector is active. |
| `httpsPort`           | number  | Port the active HTTPS connector is bound to, with the same fallback rule as `httpPort`.                                                                           |
| `dynamicPortEnabled`  | boolean | Whether the node may pick the next free port when the configured one is taken (`http.enable-dynamic-port`).                                                      |
| `portRange`           | number  | Size of the port range searched when dynamic ports are enabled (`http.port-range`).                                                                              |
| `basicAuthEnabled`    | boolean | Whether HTTP basic authentication is enforced on this node.                                                                                                      |
| `mutualTlsEnabled`    | boolean | Whether the active HTTPS connector requires a client certificate. This reflects the effective TLS context, not merely whether a trust store is configured.         |

#### Response Example

```json
{
  "httpEnabled": true,
  "httpsEnabled": false,
  "contextPath": "/",
  "configuredHttpPort": 8080,
  "configuredHttpsPort": 8443,
  "httpPort": 8080,
  "httpsPort": 8443,
  "dynamicPortEnabled": false,
  "portRange": 100,
  "basicAuthEnabled": false,
  "mutualTlsEnabled": false
}
```

</details>

### Get Job Checkpoint Overview

<details>
 <summary><code>GET</code> <code><b>/jobs/checkpoints/:jobId</b></code> <code>(Return checkpoint overview of every pipeline).</code></summary>

#### Path Parameter

- `jobId`: required job identifier.

#### Response Example

```json
{
  "jobId": "1234567890",
  "generatedAt": 1720000006500,
  "updatedAt": 1720000000123,
  "pipelines": [
    {
      "pipelineId": 1,
      "counts": {
        "triggered": 10,
        "completed": 8,
        "failed": 1,
        "inProgress": 1,
        "restored": 2
      },
      "latestCompleted": {
        "checkpointId": 9,
        "checkpointType": "CHECKPOINT_TYPE",
        "status": "COMPLETED",
        "triggerTimestamp": 1720000000000,
        "completedTimestamp": 1720000000450,
        "durationMillis": 450,
        "stateSize": 128934
      },
      "latestFailed": {
        "checkpointId": 8,
        "checkpointType": "CHECKPOINT_TYPE",
        "status": "FAILED",
        "triggerTimestamp": 1719999995000,
        "failureReason": "CHECKPOINT_EXPIRED"
      },
      "latestSavepoint": null,
      "inProgress": [
        {
          "checkpointId": 10,
          "checkpointType": "CHECKPOINT_TYPE",
          "triggerTimestamp": 1720000005000,
          "acknowledged": 2,
          "total": 4
        }
      ],
      "history": [
        {
          "pipelineId": 1,
          "checkpoint": {
            "checkpointId": 9,
            "checkpointType": "CHECKPOINT_TYPE",
            "status": "COMPLETED",
            "triggerTimestamp": 1720000000000,
            "completedTimestamp": 1720000000450,
            "durationMillis": 450,
            "stateSize": 128934
          }
        }
      ]
    }
  ]
}
```
</details>

#### Field Description

| Field | Description |
| --- | --- |
| `jobId` | Job ID. |
| `generatedAt` | When this response was produced, in epoch milliseconds, taken from the clock of the member that served it. Always present, including when there is no overview to report. Use this, not `updatedAt`, to work out how long an `inProgress` checkpoint has been running: subtract its `triggerTimestamp` from this value. That subtraction assumes member clocks are NTP-synchronised: when the master cannot be reached the request is served by another member, so the two timestamps can come from different nodes. |
| `updatedAt` | When the overview was last written, in epoch milliseconds — that is, the time of the most recent checkpoint event (trigger, acknowledgement, completion, failure or restore). It does **not** advance while a checkpoint is simply waiting, so it is not a response timestamp and cannot be used to age an in-progress checkpoint. Absent when the monitor has nothing recorded for the job. |
| `pipelines` | List of pipeline statistics. |
| `pipelines[].pipelineId` | Pipeline ID. |
| `pipelines[].counts.triggered/completed/failed/inProgress/restored` | Checkpoint statistics:<br/>- `triggered`: total triggered checkpoints.<br/>- `completed`: total successful checkpoints.<br/>- `failed`: total failed checkpoints.<br/>- `inProgress`: checkpoints currently running.<br/>- `restored`: number of restore (including savepoint) attempts. |
| `pipelines[].latestCompleted/latestFailed/latestSavepoint` | Metadata of the latest completed/failed/savepoint checkpoints (see table below for field definitions). |
| `pipelines[].inProgress` | Ongoing checkpoints with details:<br/>- `checkpointId`: ID of the running checkpoint.<br/>- `checkpointType`: type (`CHECKPOINT_TYPE`, savepoint, etc.).<br/>- `triggerTimestamp`: when it was triggered (ms).<br/>- `acknowledged`: number of subtasks that have ACKed.<br/>- `total`: total subtasks requiring ACK. |
| `pipelines[].history` | Ring-buffer history (default 32 entries) ordered latest-first; each entry contains `pipelineId` plus checkpoint metadata. |

Checkpoint metadata fields:

| Field | Description |
| --- | --- |
| `checkpointId` | Checkpoint identifier. |
| `checkpointType` | Checkpoint type. |
| `status` | `COMPLETED`, `FAILED`, or `CANCELED`. |
| `triggerTimestamp` | Trigger time in milliseconds. |
| `completedTimestamp` | Completion time (only for success). |
| `durationMillis` | Duration in milliseconds. |
| `stateSize` | State size in bytes. |
| `failureReason` | Failure/cancel reason, optional. |

### Get Job Checkpoint History

<details>
 <summary><code>GET</code> <code><b>/jobs/checkpoints/history/:jobId</b></code> <code>(Return checkpoint history records.)</code></summary>

#### Query Parameters

| Name | Description |
| --- | --- |
| `jobId` | Required job ID (path). |
| `pipelineId` | Optional pipeline filter. |
| `limit` | Optional limit (default 20). |
| `status` | Optional status filter: `COMPLETED`, `FAILED`, `CANCELED`. |

#### Response Example

```json
[
  {
    "pipelineId": 1,
    "checkpoint": {
      "checkpointId": 9,
      "checkpointType": "CHECKPOINT_TYPE",
      "status": "COMPLETED",
      "triggerTimestamp": 1720000000000,
      "completedTimestamp": 1720000000450,
      "durationMillis": 450,
      "stateSize": 128934
    }
  },
  {
    "pipelineId": 1,
    "checkpoint": {
      "checkpointId": 8,
      "checkpointType": "CHECKPOINT_TYPE",
      "status": "FAILED",
      "triggerTimestamp": 1719999995000,
      "failureReason": "CHECKPOINT_EXPIRED"
    }
  }
]
```
</details>

#### Field Description

| Field | Description |
| --- | --- |
| `pipelineId` | ID of the pipeline to which the record belongs. |
| `checkpoint` | Checkpoint metadata described above. |

------------------------------------------------------------------------------------------

### Get Job Realtime Observability Metrics

These APIs are used by the Web UI realtime metrics view. They do not depend on Telemetry and do not write historical data to disk. The master only keeps recent in-memory buckets.

See [Realtime Observability](realtime-observability.md) for configuration and metric semantics.

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs</b></code> <code>(List realtime metric state and window information for running jobs.)</code></summary>

#### Response

```json
{
  "jobs": [
    {
      "jobId": 12345,
      "enabled": true,
      "bucketMs": 5000,
      "retentionMinutes": 3,
      "latestBucketStartMs": 1700000000000
    }
  ],
  "collector": {
    "pollIntervalMs": 5000,
    "fetchTimeoutMs": 3000,
    "lastCollectStartMs": 1700000000000,
    "lastCollectEndMs": 1700000001200,
    "lastRawMetricsFetchCostMs": 120,
    "lastRawMetricsBlobs": 2,
    "collectFailureCount": 0
  }
}
```

The `collector` object reports the realtime collector lifecycle on the master (poll interval, last collection timings and the failure counter).

</details>

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs/{'{'}jobId{'}'}/vertices?windowMs=600000</b></code> <code>(Return Source/Transform/Sink vertex time series.)</code></summary>

#### Query Parameters

| Name | Required | Type | Description |
| --- | --- | --- | --- |
| `windowMs` | No | long | Query window in milliseconds. Defaults to 3 minutes and is capped at 10 minutes. |

#### Response Structure

```json
{
  "enabled": true,
  "bucketMs": 5000,
  "fromMs": 1700000000000,
  "toMs": 1700000600000,
  "vertices": [
    {
      "vertexId": 1,
      "points": [
        {
          "ts": 1700000550000,
          "sourceReadRatio": 0.12,
          "sourceIdleRatio": 0.45,
          "transformBusyRatio": 0.00,
          "sinkBusyRatio": 0.00
        }
      ]
    }
  ]
}
```

Ratio fields are in the range `0~1` and can be displayed as percentages. Fields that do not apply to a vertex type may be `0`.

</details>

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs/{'{'}jobId{'}'}/edges?windowMs=600000</b></code> <code>(Return queue/edge downstream wait ratio and queue fill ratio time series.)</code></summary>

#### Query Parameters

| Name | Required | Type | Description |
| --- | --- | --- | --- |
| `windowMs` | No | long | Query window in milliseconds. Defaults to 3 minutes and is capped at 10 minutes. |

#### Response Structure

```json
{
  "enabled": true,
  "bucketMs": 5000,
  "fromMs": 1700000000000,
  "toMs": 1700000600000,
  "edges": [
    {
      "queueId": -101,
      "targetVertexId": 50,
      "points": [
        {
          "ts": 1700000550000,
          "bpRatio": 0.78,
          "queueFillRatio": 0.92,
          "queueSize": 46,
          "queueCapacity": 50
        }
      ]
    }
  ]
}
```

</details>

------------------------------------------------------------------------------------------

### Pause, Resume Or Delete A Job

There is no dedicated `pause`, `resume` or `delete` endpoint. Use the existing job endpoints as follows:

| Goal                                   | How                                                                                                                                                                                                        |
|-----------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Pause a running job (stop now, resume later) | Call [`/stop-job`](#stop-a-job) with `isStopWithSavePoint: true`. The job stops and a savepoint of its current state is persisted.                                                                       |
| Resume a paused job                     | Call [`/submit-job`](#submit-a-job) again with `restoreMode=SAVEPOINT`, `restoreSourceJobId=<stopped-job-id>`, and the same job config. The job restores from its latest savepoint for that source job. The legacy `isStartWithSavePoint: true` with the same `jobId` remains supported. |
| Delete a job                            | There is no delete endpoint. Stop the job with [`/stop-job`](#stop-a-job) if it is still running. Once a job reaches a finished state, its record is removed automatically after `history-job-expire-minutes` (default 1440 minutes) elapses -- see [History Job Expiry Configuration](separated-cluster-deployment.md#44-history-job-expiry-configuration). |

**Note:** `CHECKPOINT` requires `restoreSourceJobId`; `SAVEPOINT` may use `jobId` when `restoreSourceJobId` is omitted. `isStartWithSavePoint: true` remains a legacy
shortcut and requires `jobId` to be provided in the request; submitting without a `jobId` in that
case fails with `Please provide jobId when start with save point.`

**Restore guard:** both explicit restore requests and legacy `isStartWithSavePoint=true` requests
are refused with HTTP `400` if the source is known and has not reached an end state
(`FINISHED`, `FAILED`, `CANCELED` or `SAVEPOINT_DONE`), for example
`restoreSourceJobId=42 is still RUNNING; stop or cancel the source job before restoring from its checkpoint state`.
Stop, savepoint or cancel the source job and wait for it to reach an end state before retrying.
If the source job's checkpoint or savepoint state
has already been cleaned up, the submission fails with
`No checkpoint found for jobId=..., restoreMode=..., restoreSourceJobId=...`.
