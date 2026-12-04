# RESTful API V2

SeaTunnel有一个用于监控的API，可用于查询运行作业的状态和统计信息，以及最近完成的作业。监控API是RESTful风格的，它接受HTTP请求并使用JSON数据格式进行响应。

:::tip
该 API 由 SeaTunnel Engine（Zeta）的 server 提供，因此只在作业运行于 Zeta 引擎时可用；作业运行在 Flink 或 Spark 引擎上时不可用，此时请使用对应引擎自身的工具提交和监控作业。
:::

## 概述

v2 版本的 API 和 Web UI 都由内嵌 Jetty 提供，与 v1 版本保持相同的接口规范。只有当
`seatunnel.engine.http.enable-http = true` 或 `enable-https = true` 时，Jetty 才会启动。

这里需要区分两个容易混淆的“默认值”来源：

- 代码默认值：`enable-http = false`、`enable-https = false`、`port = 8080`、`context-path = ""`、`enable-dynamic-port = false`、`port-range = 100`、`upload-max-file-size-mb = 10`、`upload-max-request-size-mb = 10`、`log-response-max-size-mb = 64`
- 发行包自带的 `seatunnel.yaml` 示例：默认写入了 `enable-http: true` 和 `port: 8080`

因此，直接使用发行包自带配置启动时，Web UI 和 REST API 通常会监听
`http://<host>:8080/`。如果你是自己精简配置文件、按代码默认值装配配置，或者把
`enable-http` 删掉了，那么 Jetty 默认不会启动。

固定端口示例如下：

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
```

如需在 `port` 到 `port + port-range` 范围内自动挑选空闲端口，再显式开启动态端口：

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      enable-dynamic-port: true
      port-range: 100
```

同时也可以配置 `context-path`，配置如下：

```yaml

seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      context-path: /seatunnel
```

上传的配置文件有大小上限，避免单个请求把 Master 的临时目录写满或把堆内存吃光。这两个配置只作用于
`/submit-job/upload`，取值小于等于 `0` 表示不限制：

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

## Web UI 与 8080 排查

- 如果 `http://<host>:8080/` 打不开，先检查 `seatunnel.engine.http.enable-http` 或 `enable-https` 是否真的开启；仅配置 `hazelcast.yaml` 中的 `network.rest-api.enabled` 不能替代 Jetty 开关。
- 如果同时开启 HTTP 和 `enable-dynamic-port = true`，实际监听端口可能不是 8080，而是 `port` 到 `port + port-range` 之间的第一个空闲端口。以 Jetty 启动日志 `SeaTunnel REST service started on http port xxx` 为准。`/logs` 和 `/loggers?scope=cluster` 会解析并报告各节点实际绑定的 HTTP 端口。配置中的 `port` 保持不变，即使多个节点共享同一个 HTTP 配置对象也不例外。
- 如果配置了 `context-path = /seatunnel`，Web UI 首页和 REST 路径都会整体前移，例如概览接口会变成 `/seatunnel/overview`。
- Web UI 静态资源和 REST API 共用同一个 Jetty 服务。只要 Jetty 没启动，两者都会一起不可用。
- 如果地址栏显示的是 `/#/overview` 这类 Web UI 路由，但页面是 Jetty 的 `HTTP ERROR 404 Not Found`，且其中 `URI: /%23/overview`，说明客户端把 URL fragment 做了百分号编码后当路径发送。只要该节点带有 Web UI，SeaTunnel 就会对这类 `GET` 或 `HEAD` 请求返回 `302` 以及 `Location: <context-path>/#<route>`，浏览器会落到它本意要打开的路由。可用 `curl -i --path-as-is 'http://<host>:8080/%23/overview'` 观察该重定向；配置了 `context-path` 时，重定向会保留该前缀。

## 开启 HTTPS

请参考 [security](security.md)

## API参考

[REST v2 只读接口的 OpenAPI 3.1 规范](openapi-v2.yaml)目前仅覆盖 `GET /overview` 和 `GET /resource/workers`。下文的其他接口仍有文档，但尚未纳入机器可读规范。该规范与 Servlet 路由注册及响应测试一起维护。使用生成的客户端时，请按实际地址、端口及可选的上下文路径设置基础 URL。是否使用 Basic 认证取决于服务端配置；向非本机发送凭据时请使用 HTTPS。

### 获取 Connector 的 OptionRule

<details>
 <summary><code>GET</code> <code><b>/option-rules?type=source&plugin=FakeSource</b></code> <code>(返回 Connector 运行时完整的 OptionRule 元数据。)</code></summary>

#### 参数

> |  参数名称  | 是否必传 | 参数类型 |                   参数描述                    |
> |--------|------|------|-----------------------------------------|
> | type   | 是    | string | 插件类型，支持 `source`、`sink` 和 `transform` |
> | plugin | 是    | string | connector 的 factory identifier，例如 `FakeSource` 或 `Console` |

#### 响应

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

**说明:**
- 响应结果来自运行时 plugin discovery，会跟随服务端实际安装的 connector 版本。
- `requiredOptions[].ruleType` 可能是 `ABSOLUTELY_REQUIRED`、`EXCLUSIVE`、`BUNDLED` 或 `CONDITIONAL`。
- `optionRule.conditionRules` 会递归返回嵌套条件规则；当 connector 未定义嵌套规则时，该字段返回空数组。
- 对于条件规则，会同时返回 `expression` 和 `expressionTree`，便于 Web 做动态表单渲染。
- 条件必填项和嵌套规则的每个判断条件位于 `expressionTree.condition`，表达式节点通过 `next` 连接到下一项。下面是 `A OR B AND C` 的节选，求值顺序为 `A || (B && C)`。为便于查看，仅列出选项键和连接关系。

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

- 独立的 `valueConstraints[].conditionTree` 由条件节点本身携带 `operator` 和 `next`。CLI 采用相同的优先级。[CLI 元数据导出](../../architecture/configuration-and-option-system.md#导出连接器元数据)
- `optionRule.valueConstraints` 描述值级别的校验规则，包括数值范围、字符串模式匹配以及跨字段比较等。每个条目同时提供人类可读的 `expression` 字符串和便于程序处理的结构化 `conditionTree`。当连接器未定义值约束时，该数组为空。
- 在 `conditionTree` 中，`compareOperator` 字段在 `EQUAL` 场景下为 `null`，其他情况下会返回运行时规则暴露的操作符符号，例如 `>=`、`is not blank` 或 `extension`。`compareOption` 字段仅在跨字段比较场景下有值。
- `conditionOperator` 是稳定的操作符标识，可选值包括 `EQUAL`、`GREATER_OR_EQUAL`、`NOT_BLANK`、`FIELD_LESS_THAN`、`EXTENSION` 等；`conditionOperatorCategory` 是操作符的分类，可选值包括 `NUMERIC`、`STRING`、`COLLECTION`、`EQUALITY`、`EXTENSION` 等。
- 对于 `EXTENSION` 条件，`expectValue` 承载的是 `ConditionExtension.description()` 返回的规则说明文本。

</details>

------------------------------------------------------------------------------------------

### 返回Zeta集群的概览

<details>
 <summary><code>GET</code> <code><b>/overview?tag1=value1&tag2=value2</b></code> <code>(Returns an overview over the Zeta engine cluster.)</code></summary>

#### 参数

> |  参数名称  | 是否必传 | 参数类型 |           参数描述           |
> |--------|------|------|--------------------------|
> | tag键值对 | 否    | 字符串  | 一组标签值, 通过该标签值过滤满足条件的节点信息 |

#### 响应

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

**注意:**
- 当你使用`dynamic-slot`时, 返回结果中的`unassignedSlot`将始终为0, 因为动态slot是按需创建的, 不会预先注册; `totalSlot`反映的是当前已被任务占用的slot数量. 设置`dynamic-slot: false`使用固定slot后, 将正确返回集群中总共的slot数量以及未分配的slot数量.
- 当添加标签过滤后, `workers`, `totalSlot`, `unassignedSlot`将返回满足条件的节点的相关指标. 注意`runningJobs`等job相关指标为集群级别结果, 无法根据标签进行过滤.

</details>

------------------------------------------------------------------------------------------

### 查询 Worker 资源

<details>
 <summary><code>GET</code> <code><b>/resource/workers</b></code> <code>(返回已注册 Worker 的当前资源快照。)</code></summary>

#### 参数

无。

#### 响应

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

**说明：**

- 固定 Slot 模式的 Worker 返回 `totalSlots`、`usedSlots` 和 `freeSlots`。
- 动态 Slot 模式的 Worker 没有固定的 Slot 容量。此时，`totalSlots` 表示当前已跟踪的已分配和未分配 Slot 总数，`freeSlots` 表示当前未分配数量。解释容量时，请结合 `dynamicSlot` 以及 CPU 和堆内存字段。
- 当无法读取 Master 端的资源快照时（包括 Master 选举期间），`available` 为 `false`。此时 `workers` 为空，客户端应重试，而不应将该响应解释为空集群。
- `collectedAt` 是 Master 构建本次响应时的毫秒时间戳。Worker 字段来自资源管理器收到的最近一次心跳，并不与 `/system-monitoring-information` 构成原子快照。
- 如果最近一次 Worker 心跳尚未包含资源或使用率数据，对应字段不会返回。
- 开启 Worker 分组后，每个 Worker 还会返回 `workerName`（它在 Worker 分组中的名称）和 `workerGroups`（它参与调度的分组）。如果某个 Worker 上报的名称已经被其他 Worker 使用，它的 `workerGroups` 为空；没有按 Worker 分组调度作业时（`GET /worker-groups` 的 `state` 不是 `READY`），所有 Worker 的 `workerGroups` 都为空。Worker 分组关闭时不返回这两个字段。

</details>

------------------------------------------------------------------------------------------

### 查询 Worker 分组

<details>
 <summary><code>GET</code> <code><b>/worker-groups</b></code> <code>(返回 Worker 分组、分组成员以及每个成员是否已注册。)</code></summary>

#### 参数

无。

#### 响应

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

**说明：**

- Worker 分组关闭时，`enabled` 为 `false`，此时 `groups` 为空。配置方式请参考 [资源隔离](resource-isolation.md)。
- `state` 表示当前是否按 Worker 分组调度作业。正常运行时为 `READY`。为 `UNREADABLE` 或 `RECOVERING` 时，在恢复 Worker 分组之前不会调度任何作业，请参考[恢复 Worker 分组](#恢复-worker-分组)。Worker 分组关闭时不返回该字段。
- Worker 分组每被成功修改一次，`version` 加一。每次有节点成为当前 Master 时，`version` 也会增大，请参考[资源隔离](resource-isolation.md#分组定义保存在哪里)。只有在没有开启 Worker 分组时，`version` 才为 `0`。可以让一次修改以它为前提，请参考[修改 Worker 分组](#修改-worker-分组)。
- `unreadableVersion` 和 `unreadableDocument` 只在 `state` 为 `UNREADABLE` 或 `RECOVERING` 时返回。它们是无法读取的那份 Worker 分组的版本和内容，内容与保存时完全一致。`state` 为 `UNREADABLE` 时，`version` 就是这个版本，并且 `groups` 为空。
- `groups` 先列出内置的 `default` 分组，再按定义的顺序列出已定义的分组。`excludedFromDefault` 列出已从 `default` 中移除的 Worker，其余已注册的 Worker 都是 `default` 的成员。
- `registered` 为 `false` 的成员已被列入分组，但当前没有已注册的 Worker 使用该名称，所以没有 `address`。
- `totalSlots` 和 `freeSlots` 是分组内已注册成员的合计，仅用于展示。属于多个分组的 Worker 会在每个分组中各统计一次，所以不同分组的数值不能相加，分组也不会预留这些 Slot。
- 当无法读取 Master 端的快照时，`available` 为 `false`。客户端应重试，而不应将该响应解释为没有分组的集群。

</details>

------------------------------------------------------------------------------------------

### 修改 Worker 分组

每个请求只修改一个分组，或者分组中的一个 Worker。请求中没有提到的分组保持不变，所以不需要先读取，也不需要重新发送其他分组。

| 请求                                            | 作用                                   |
|-------------------------------------------------|----------------------------------------|
| `POST /worker-groups/:group`                    | 创建分组，或者替换已有分组的全部成员。 |
| `DELETE /worker-groups/:group`                  | 删除分组。                             |
| `POST /worker-groups/:group/workers/:worker`    | 向分组中添加一个 Worker。              |
| `DELETE /worker-groups/:group/workers/:worker`  | 从分组中移除一个 Worker。              |

这四个请求接受相同的请求参数，响应方式也相同。

#### 请求参数

> | 参数名  | 是否必填 | 类型 | 描述                                                                                                                         |
> |---------|----------|------|------------------------------------------------------------------------------------------------------------------------------|
> | version | optional | long | `GET /worker-groups` 返回的 `version`。只有 Worker 分组仍处于该版本时才会执行修改。不带该参数时，修改直接作用于当前的 Worker 分组。 |

#### 响应

修改成功时返回修改后的 Worker 分组。响应的字段与 `GET /worker-groups` 相同，并带有新的 `version`。

没有生效的请求不会修改任何内容，并返回：

```json
{
  "status": "fail",
  "message": "Worker 'worker-d' is not a member of worker group 'A'."
}
```

| HTTP 状态码 | 含义                                                                                                                                   |
|-------------|----------------------------------------------------------------------------------------------------------------------------------------|
| `400`       | 请求格式不正确：路径或请求体有误、名称不合法、包含未知的请求参数、创建、替换或删除内置的 `default` 分组，或者 Worker 分组未开启。        |
| `404`       | 分组没有定义，或者要移除的 Worker 不是该分组的成员。                                                                                   |
| `409`       | 请求与当前状态冲突：`version` 已过期、要删除的分组正在被运行中或等待中的作业使用、保存的 Worker 分组无法读取（`state` 为 `UNREADABLE`），或者在处理请求的过程中有另一个 Master 接管。请重新读取 Worker 分组后再重试。 |

<details>
 <summary><code>POST</code> <code><b>/worker-groups/:group</b></code> <code>(创建 Worker 分组，或者替换已有分组的全部成员。)</code></summary>

#### 请求体

分组成员 Worker 的名称，格式为 JSON 数组。请求体必须提供。没有成员的分组请发送 `[]`。

```json
["worker-a", "worker-b"]
```

#### 示例

`curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a", "worker-b"]'`

- 分组名称只能包含字母、数字、`-`、`_` 和 `.`，长度为 1 到 63 个字符。
- Worker 名称是 Worker 的 `worker-name`，没有配置时是它的地址，格式为 `host:port`。名称不能包含空白字符或 `/`。
- 可以写入尚未注册的 Worker。使用该名称的 Worker 注册后就会被使用。

</details>

<details>
 <summary><code>DELETE</code> <code><b>/worker-groups/:group</b></code> <code>(删除 Worker 分组。)</code></summary>

#### 示例

`curl -X DELETE http://localhost:8080/worker-groups/A`

分组中的 Worker 仍然保持注册，并保留它们所属的其他分组。正在运行或等待中的作业所使用的分组不能删除，请求会返回 `409`，但可以修改这类分组的成员。正在提交的作业所指定的分组同样如此。新的 Master 刚接管时，在它恢复完运行中的作业之前，删除分组的请求同样会返回 `409`。

</details>

<details>
 <summary><code>POST</code> <code><b>/worker-groups/:group/workers/:worker</b></code> <code>(向分组中添加一个 Worker。)</code></summary>

#### 示例

`curl -X POST http://localhost:8080/worker-groups/A/workers/worker-c`

分组必须已经定义。不能向不存在的分组添加 Worker，所以分组名称拼写错误时会返回 `404`，而不会创建新的分组。

分组为 `default` 时，会把之前从内置分组中移除的 Worker 放回去：

`curl -X POST http://localhost:8080/worker-groups/default/workers/worker-c`

</details>

<details>
 <summary><code>DELETE</code> <code><b>/worker-groups/:group/workers/:worker</b></code> <code>(从分组中移除一个 Worker。)</code></summary>

#### 示例

`curl -X DELETE http://localhost:8080/worker-groups/A/workers/worker-c`

该 Worker 仍然保持注册，并保留它所属的其他分组。如果它不是该分组的成员，请求会返回 `404`。

分组为 `default` 时，会把该 Worker 从内置分组中移除。之后只有它所属分组的作业才会使用它：

`curl -X DELETE http://localhost:8080/worker-groups/default/workers/worker-c`

</details>

**说明：**

- 修改对之后申请的 Slot 生效，已经在运行的作业不会被迁移。详细说明请参考 [资源隔离](resource-isolation.md)。
- 如果请求要求的状态已经存在，例如添加一个已经是成员的 Worker，请求会成功，并且 `version` 保持不变。
- 修改按顺序逐个执行，所以同时修改不同分组或不同 Worker 的请求都会成功。需要两个请求才能完成的修改不是原子的，例如把一个 Worker 从一个分组移到另一个分组。
- 内置的 `default` 分组没有成员列表。每个 Worker 在被移除之前都属于它，所以只有 `/worker-groups/default/workers/:worker` 上的请求适用于它。
- 请求可以发送到任意一个提供 REST API 的节点，由当前的 Master 执行。
- 返回 `200` 的修改已经保存，之后接管的 Master 会从它开始。在另一个 Master 接管的过程中到达的请求可能返回 `409`：它不会替换新的 Master 的 Worker 分组。请重新读取 Worker 分组，如果修改没有生效，再重新发送请求。
- 这些接口的保护方式与其他接口相同：开启 `enable-basic-auth` 后需要提供凭证，请参考 [安全](security.md)。

------------------------------------------------------------------------------------------

### 恢复 Worker 分组

只有当 `GET /worker-groups` 返回的 `state` 为 `UNREADABLE` 或 `RECOVERING` 时才需要这两个请求：保存的 Worker 分组无法读取，在恢复并检查分组之前不会调度任何作业。此时的行为请参考 [资源隔离](resource-isolation.md#保存的分组定义无法读取时)。

| 请求                          | 作用                                                                                       |
|-------------------------------|--------------------------------------------------------------------------------------------|
| `POST /recover-worker-groups` | 把保存的版本中能够读取的最新一个重新作为 Worker 分组。仍然不调度作业，但可以再次修改分组。 |
| `POST /resume-worker-groups`  | 恢复调度，作业按当前的 Worker 分组调度。                                                   |

这两个请求没有请求体，并接受[修改 Worker 分组](#修改-worker-分组)中可选的 `version` 请求参数。它们返回请求执行后的 Worker 分组，字段与 `GET /worker-groups` 相同；被拒绝时的响应方式与修改请求相同。

| HTTP 状态码 | 含义                                                                                                             |
|-------------|------------------------------------------------------------------------------------------------------------------|
| `400`       | 请求格式不正确：URL 后面带有路径、包含未知的请求参数，或者 Worker 分组未开启。                                   |
| `409`       | 请求与 `state` 不符、`version` 已过期，或者在处理请求的过程中有另一个 Master 接管。只有 `UNREADABLE` 时可以恢复分组，只有 `RECOVERING` 时可以恢复调度。 |

<details>
 <summary><code>POST</code> <code><b>/recover-worker-groups</b></code> <code>(把能够读取的最新版本重新作为 Worker 分组。)</code></summary>

#### 示例

`curl -X POST http://localhost:8080/recover-worker-groups`

#### 响应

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

- 在无法读取的版本之下、能够读取的最新一个保存版本会重新成为 Worker 分组。它以新的 `version` 保存，新的 `version` 高于无法读取的版本，所以版本不会变小。如果保存的版本都无法读取，Worker 分组从没有任何分组开始。
- 恢复出来的 Worker 分组比丢失的那份旧。请把 `groups` 和 `excludedFromDefault` 与 `unreadableDocument` 进行比较，并用[修改 Worker 分组](#修改-worker-分组)中的请求补上缺少的修改。
- 这个请求不会删除任何已保存的内容。

</details>

<details>
 <summary><code>POST</code> <code><b>/resume-worker-groups</b></code> <code>(按恢复后的 Worker 分组重新调度作业。)</code></summary>

#### 示例

`curl -X POST 'http://localhost:8080/resume-worker-groups?version=6'`

- 响应中的 `state` 为 `READY`，并带有新的 `version`。`unreadableVersion` 和 `unreadableDocument` 不再返回，因为无法读取的那份保存内容已被删除。
- 带上 `version` 时，只有 Worker 分组仍处于你检查过的版本才会恢复调度。
- 等待中的作业会启动。服务端不会重新提交这期间被拒绝的作业。

</details>

------------------------------------------------------------------------------------------

### 查询作业及其当前状态的概览

<details>
 <summary><code>GET</code> <code><b>/running-jobs?page=1&rows=10</b></code> <code>(查询作业及其当前状态的概览。)</code></summary>

#### 参数

> | 参数名称 | 是否必传 | 参数类型 | 参数描述 |
> |------|------|------|------|
> | page | 否    | int  | 页号   |
> | rows | 否    | int  | 每页行数 |

#### 响应

```json
[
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

**说明:**
- `metrics` 对象的键遵循引擎的指标命名：除 `SourceReceivedCount` 和 `SinkWriteCount` 外，还可能包含 `SinkCommitted*`、`*Bytes`、`*Qps`、`IntermediateQueueSize`、`FlushSignal*` 以及 `Table*` 等条目。
- 当传入 `page` 参数时，响应会被包装为 `{"data": [...], "total": n}`（与 `/finished-jobs` 相同）；不传分页参数时返回上面的裸数组。

</details>

------------------------------------------------------------------------------------------

### 获取运行中作业摘要

<details>
 <summary><code>GET</code> <code><b>/running-jobs/summary</b></code> <code>(返回不包含 DAG 和指标的轻量运行中作业列表。)</code></summary>

#### 参数

| 查询参数 | 是否必填 | 默认值 | 描述 |
|---------|---------|--------|------|
| `full`  | 否       | `false` | 设置为 `true` 时，该接口返回与 `/running-jobs` 相同的完整作业列表（包含 DAG 和指标），而不是轻量摘要。 |

#### 响应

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

**说明:**
- 这是 `/running-jobs` 的轻量版本，Web UI 会使用该接口：每个作业只返回 `jobId`、`jobName`、`jobStatus` 和 `createTime`，不解析 DAG 和指标。
- 追加 `?full=true` 可以绕过摘要形式，获取 `/running-jobs` 的完整响应。

</details>

------------------------------------------------------------------------------------------

### 查看 Pending 队列详细信息

<details>
 <summary><code>GET</code> <code><b>/pending-jobs?jobId=123&limit=10</b></code> <code>(用于排查作业长时间处于 PENDING 的原因。)</code></summary>

#### 参数

> | 参数名称 | 是否必传 | 参数类型 | 描述                             |
> |----------|----------|----------|--------------------------------|
> | jobId    | 可选     | long     | 只查看指定作业的诊断信息。当同时提供 `jobId` 和 `limit` 时，`jobId` 优先生效，`limit` 将被忽略。 |
> | limit    | 可选     | integer  | 限制返回的PENDING作业数量。当提供 `jobId` 参数时此参数将被忽略。 |
> | pretty   | 可选     | boolean  | 传入 `true` 时返回格式化 JSON，并格式化时间戳。   |

#### 响应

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

当 `pretty=true` 时，接口会返回格式化后的 JSON，并把 `oldestEnqueueTimestamp`、`newestEnqueueTimestamp`、`enqueueTimestamp`、`checkTime` 转为 `yyyy-MM-dd HH:mm:ss` 字符串，方便排查。

响应中包含：

- **queueSummary**：Pending 队列整体信息总结
  - `size`：当前排队的 Job 数量。
  - `scheduleStrategy`：调度策略，决定资源不足时的处理方式。
  - `oldestEnqueueTimestamp` / `newestEnqueueTimestamp`：最久/最新进入 Pending 队列 Job 的时间戳（毫秒）。
  - `lackingTaskGroups`：尚未分配 Slot 的 TaskGroup 数量。**注意**：该值仅统计当前响应中返回的作业子集（即受 `limit` 参数限制或 `jobId` 过滤后的作业），而非整个 Pending 队列的完整统计。如需查看所有 Pending 作业的完整统计信息，请不带 `limit` 参数调用此接口。
- **clusterSnapshot**：当前集群的资源视图。
  - `totalSlots` / `assignedSlots` / `freeSlots`：Slot 总数、已分配数、剩余数。
  - `workerCount`：Worker 数量。
  - `workers[]`：
    - `address`：Worker 地址（host:port）。
    - `tags`：Worker 自带的标签。
    - `totalSlots` / `freeSlots`：Worker 的 Slot 总数与剩余数。
    - `dynamicSlot`：是否启用动态 Slot。
    - `cpuUsage` / `memUsage`：系统负载采样（只有当 `slot-allocate-strategy: SYSTEM_LOAD` 才会有该值）
    - `runningJobIds[]`：当前占用 Worker Slot 的 JobId 列表。
- **pendingJobs[]**：队列中的每个 Job 的诊断信息。
  - `jobId` / `jobName`：作业标识。
  - `pendingSourceState`：取值：`SUBMIT`,`RESTORE`。
  - `jobStatus`：物理计划记录的状态（固定为 `PENDING`）。
  - `enqueueTimestamp`：进入 Pending 队列的时间。
  - `checkTime`：最近一次Pending检查时间。
  - `waitDurationMs`：等待时长（`checkTime - enqueueTimestamp`）。
  - `checkCount`：已被调度线程检查的次数。
  - `totalTaskGroups` / `allocatedTaskGroups` / `lackingTaskGroups`：Job 全部 TaskGroup 数量、已分配 Slot 的数量、缺少 Slot 的数量。
  - `failureReason` / `failureMessage`：导致本次资源申请失败的归类及具体信息（如 `RESOURCE_NOT_ENOUGH`、`REQUEST_FAILED` 等）。
  - `tagFilter`：Job 要求的 Worker 标签（若配置）。
  - `workerGroup`：Job 指定的 Worker 分组，仅在开启 Worker 分组时返回。当 Job 因为分组内没有候选 Worker 而缺少 Slot 时，`failureReason` 为 `NO_REGISTERED_WORKER_IN_GROUP`（没有已注册的 Worker 属于该分组）或 `NO_GROUP_MEMBER_MATCHES_TAG_FILTER`（分组内有已注册的成员，但都不匹配 Job 的 `tag_filter`），并且 `blockingJobIds[]` 只列出在该 Job 的候选 Worker 上占用 Slot 的 Job。没有按 Worker 分组调度作业时，`failureReason` 为 `WORKER_GROUPS_UNREADABLE` 或 `WORKER_GROUPS_RECOVERING`，请参考[恢复 Worker 分组](#恢复-worker-分组)。
  - `blockingJobIds[]`：当前占用 Slot 的其他 JobId，用来分析资源竞争。
  - `pipelines[]`：按 Pipeline 细分：
    - `pipelineId` / `pipelineName`：
    - `totalTaskGroups` / `allocatedTaskGroups` / `lackingTaskGroups`：Pipeline 里 TaskGroup 的总数、已分配 Slot 数量、缺少 Slot 的数量。
    - `taskGroupDiagnostics[]`：每个 TaskGroup 的 Slot 请求状态：
      - `taskGroupLocation`（`jobId`, `pipelineId`, `taskGroupId`）。
      - `taskFullName`：方便直接定位 source/sink。
      - `allocated`：是否已经成功申请 Slot。
      - `failureReason` / `failureMessage`：TaskGroup 层面的失败原因。
  - `lackingTaskGroupDiagnostics[]`：聚合所有 `allocated=false` 的 TaskGroup，方便快速查看缺 Slot 的具体任务。

</details>

------------------------------------------------------------------------------------------

### 返回作业的详细信息

<details>
 <summary><code>GET</code> <code><b>/job-info/:jobId</b></code> <code>(返回作业的详细信息。)</code></summary>

#### 参数

> | 参数名称  | 是否必传 | 参数类型 |  参数描述  |
> |-------|------|------|--------|
> | jobId | 是    | long | job id |

#### 响应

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

对于集群中存在的 Job，会返回 `jobId`、`jobName`、`jobStatus`、`createTime`、`startTime`、`jobDag`、`metrics` 字段。
未知 id 会返回下方描述的 `found: false` 响应。
`envOptions`, `pluginJarsUrls`, `isStartWithSavePoint` 字段在Job在RUNNING状态时会返回
`finishTime`, `errorMsg` 字段在Job结束时会返回，结束状态为不为RUNNING，可能为FINISHED，可能为CANCELED
`diagnostics` 字段在Job运行中且能从Master节点读取到诊断信息时返回。它属于辅助信息，读取失败时该字段会被省略，不会导致请求失败。该字段只在本接口返回，`/running-jobs` 不返回：为列表中的每个Job收集诊断信息会额外增加一次到Master的请求。

`diagnostics` 读取的是 Master 内存中的 Job 状态，因此与 `restoreCount` 一样，它描述的是当前这个 Master 对该 Job 的视图，而不是完整历史。Master 切换后，恢复计数与 `restoreCauses` 会从被恢复的 Job 重新开始，上一个 Master 记录的原因不会延续。

#### 指标字段说明

| 字段 | 说明 |
| --- | --- |
| IntermediateQueueSize | 中间队列的大小 |
| SourceReceivedCount | 源端接收的行数 |
| SourceReceivedQPS | 源端接收速率（行/秒） |
| SourceReceivedBytes | 源端接收的字节数 |
| SourceReceivedBytesPerSeconds | 源端接收速率（字节/秒） |
| SinkWriteCount | Sink 写入尝试行数 |
| SinkWriteQPS | Sink 写入尝试速率（行/秒） |
| SinkWriteBytes | Sink 写入尝试字节数 |
| SinkWriteBytesPerSeconds | Sink 写入尝试速率（字节/秒） |
| SinkCommittedCount | checkpoint 成功后的 Sink 已提交行数 |
| SinkCommittedQPS | Sink 已提交速率（行/秒） |
| SinkCommittedBytes | checkpoint 成功后的 Sink 已提交字节数 |
| SinkCommittedBytesPerSeconds | Sink 已提交速率（字节/秒） |
| TableSourceReceived* | 按表汇总的源指标，键格式 `TableSourceReceivedXXX#<表>` |
| TableSinkWrite* | 按表汇总的 Sink 写入尝试，键格式 `TableSinkWriteXXX#<表>` |
| TableSinkCommitted* | 按表汇总的 Sink 已提交指标，键格式 `TableSinkCommittedXXX#<表>` |

#### 诊断字段说明

| 字段 | 说明 |
| --- | --- |
| generatedAt | 采集该诊断信息的时间戳（毫秒） |
| stateTimestamps | Job 进入各状态的时间戳（毫秒），未进入过的状态不会出现。Pipeline 重启不会改变 Job 状态，因此仅凭该字段看不出重启 |
| pipelines[].pipelineId | Job 内的 Pipeline id |
| pipelines[].pipelineStatus | Pipeline 当前状态 |
| pipelines[].restoreCount | 自 Job 提交以来该 Pipeline 被恢复（重启）的次数。若 `jobStatus` 一直是 `RUNNING` 而该值不断增长，说明处于崩溃重启循环中 |
| pipelines[].maxRestoreCount | 该 Pipeline 的恢复次数上限，来自 `job.retry.times` env 配置 |
| pipelines[].restoreCauses | 该 Pipeline 此前每一次运行结束的原因，按时间从旧到新，每次恢复一条。引擎只保留当前这次尝试的错误，因此若没有该字段，仅凭 `restoreCount` 只能发现崩溃重启循环、无法知道原因。每条都会截断，且只保留最近 16 次恢复。未记录到错误的那次恢复也会列出，因为「因未知原因重启」与「因 Sink 拒绝连接而重启」是两种不同的状态 |
| pipelines[].stateTimestamps | Pipeline 进入各状态的时间戳（毫秒）。发生恢复后，新一轮的时间戳会覆盖上一轮 |
| totalPipelineRestoreCount | Job 下所有 Pipeline 的 `restoreCount` 之和 |

当查询的 Job 不存在时，仍然返回 HTTP 200，但响应中只包含请求的 id 和显式的
`found: false` 标记：

```json
{
  "jobId" : "733584788375093248",
  "found" : false
}
```

`found: false` 表示当前集群没有保留该 id 的记录：可能是 id 写错了，也可能是作业已从已完成作业历史中过期。
成功查询的响应保持原有结构，不包含 `found` 字段。旧版本引擎对未知 id 只返回 `jobId`；客户端可以将
缺少 `jobStatus` 作为兼容判断。

</details>

------------------------------------------------------------------------------------------

### 返回作业的详细信息

此API已经弃用，请使用/job-info/:jobId替代。

<details>
 <summary><code>GET</code> <code><b>/running-job/:jobId</b></code> <code>(返回作业的详细信息。)</code></summary>

#### 参数

> | 参数名称  | 是否必传 | 参数类型 |  参数描述  |
> |-------|------|------|--------|
> | jobId | 是    | long | job id |

#### 响应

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

对于集群中存在的 Job，会返回 `jobId`、`jobName`、`jobStatus`、`createTime`、`startTime`、`jobDag`、`metrics` 字段；未知 id 会返回下方的 `found: false` 响应。
`envOptions`, `pluginJarsUrls`, `isStartWithSavePoint` 字段在Job在RUNNING状态时会返回
`finishTime`, `errorMsg` 字段在Job结束时会返回，结束状态为不为RUNNING，可能为FINISHED，可能为CANCELED

未知 id 仍会返回 HTTP 200，并带有 `found: false`：

```json
{
  "jobId" : "<id>",
  "found" : false
}
```

完整说明及旧版本引擎的兼容方式请参阅 [REST API V2](rest-api-v2.md) 的 `/job-info/:jobId` 章节。

</details>

------------------------------------------------------------------------------------------

### 查询已完成的作业信息

<details>
 <summary><code>GET</code> <code><b>/finished-jobs/:state?page=1&rows=10</b></code> <code>(查询已完成的作业信息。)</code></summary>

#### 参数

> | 参数名称  |   是否必传   |  参数类型  | 参数描述                                                                              |
> |-------|----------|--------|-----------------------------------------------------------------------------------|
> | state | optional | string | finished job status. `FINISHED`,`CANCELED`,`FAILED`,`SAVEPOINT_DONE`,`UNKNOWABLE` |
> | page | 否    | int  | 页号，必须是大于 0 的整数   |
> | rows | 否    | int  | 每页行数，默认为 10，必须是大于 0 的整数 |

当传入 `page` 时，响应会被包装为 `{"data": [...], "total": n}`，其中 `total` 是分页之前匹配
`state` 的作业总数。未传入 `page` 时，直接返回数组。

`page` 或 `rows` 不是整数，或者不大于 0 时，返回 `400`。起始位置超出结果集末尾时同样返回 `400`，
而起始位置恰好等于 `total` 时返回空页。

#### 响应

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

### 返回系统监控信息

<details>
 <summary><code>GET</code> <code><b>/system-monitoring-information</b></code> <code>(返回系统监控信息。)</code></summary>

#### 参数

#### 响应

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

每个成员的请求会被并行发出，并共享一个统一截止时间（`seatunnel.engine.health-metrics-timeout-seconds`，默认 `3` 秒）。每个已知成员的条目均包含 `uuid`、`localMember` 和当前的字符串型 `tags`，包括带 `error` 的条目。超时条目还包含 `host`、`port` 和 `error: "timeout"`；分发或响应失败也会带有对应的 `error` 标记。任何能读取该接口的人（包括启用成员 REST 监听时能访问该端口的人）都能看到 tags。tags 只能用于非敏感的调度元数据，不能存放凭据或令牌。


</details>

------------------------------------------------------------------------------------------

### 提交作业

<details>
<summary><code>POST</code> <code><b>/submit-job</b></code> <code>(如果作业提交成功，返回jobId和jobName。)</code></summary>

#### 参数

> |         参数名称         |   是否必传   |  参数类型  | 参数描述                              |
> |----------------------|----------|-----------------------------------|-----------------------------------|
> | jobId                | optional | string | job id                            |
> | jobName              | optional | string | job name                          |
> | isStartWithSavePoint | optional | string | if job is started with save point |
> | restoreMode          | optional | string | 作业恢复的数据来源：`CHECKPOINT` 或 `SAVEPOINT`。详见 [作业恢复与重启](rest-api-job-lifecycle.md#6-作业恢复与重启)。 |
> | restoreSourceJobId   | optional | string | 要恢复的作业 ID，使用 `CHECKPOINT` 时必填。使用 `SAVEPOINT` 时，省略此参数则使用 `jobId`。 |
> | format               | optional | string    | 配置风格,支持json、hocon 和 sql,默认 json   |

**注意:** REST API 不支持 dry-run 功能。该功能仅通过 CLI 提供。

#### 请求体

你可以选择用json、hocon或者sql的方式来传递请求体。
JSON 请求中，每个键都会按 SeaTunnel 配置路径表达式解析：`a->b` 会生成嵌套配置，而 `job.mode` 中的点号不是路径分隔符。无法解析为路径表达式的键（例如正则字段名 `^t_nova_.*$`，或包含 `$`、`:`、`${...}` 等保留字符的键）会作为字面键保留，而不会导致请求失败；能够解析的键仍遵循原有语义：引号会被去除，未加引号的首尾空白会被裁剪。批量提交也遵循同一规则。
HOCON 请求体会先由 HOCON 解析器解析，因此包含保留字符的键必须在请求体中加引号：应写 `"$systemId" = "string"`，而不是 `$systemId = "string"`。HOCON 中的引号不会覆盖解密时的路径语义。路径解析器拒绝的键会保持为字面键；`a->b` 等合法表达式仍按路径解析。
Json请求示例：
```json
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

Hocon请求示例：
```hocon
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

SQL请求示例：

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
#### 响应

```json
{
    "jobId": "733584788375666689",
    "jobName": "rest_api_test"
}
```

</details>

------------------------------------------------------------------------------------------
### 提交作业来源上传配置文件

<details>
<summary><code>POST</code> <code><b>/submit-job/upload</b></code> <code>(如果作业提交成功，返回jobId和jobName。)</code></summary>

#### 参数

> |         参数名称         |   是否必传   |  参数类型  | 参数描述                              |
> |----------------------|----------|-----------------------------------|-----------------------------------|
> | jobId                | optional | string | job id                            |
> | jobName              | optional | string | job name                          |
> | isStartWithSavePoint | optional | string | if job is started with save point |
> | restoreMode          | optional | string | 作业恢复的数据来源：`CHECKPOINT` 或 `SAVEPOINT`。详见 [作业恢复与重启](rest-api-job-lifecycle.md#6-作业恢复与重启)。 |
> | restoreSourceJobId   | optional | string | 要恢复的作业 ID，使用 `CHECKPOINT` 时必填。使用 `SAVEPOINT` 时，省略此参数则使用 `jobId`。 |

#### 请求体
上传文件key的名称是config_file，支持以下格式：
- `.json` 文件：按照 JSON 格式解析
- `.conf` 或 `.config` 文件：按照 HOCON 格式解析
- `.sql` 文件：按照 SQL 格式解析，支持 CREATE TABLE 和 INSERT INTO 语法

单个文件大小受 `seatunnel.engine.http.upload-max-file-size-mb`（默认 10 MB）限制，单个请求的总大小受
`upload-max-request-size-mb`（默认 10 MB）限制。超出上限的请求会在解析配置之前被拒绝。

curl Example

```bash
# 上传 HOCON 配置文件
curl --location 'http://127.0.0.1:8080/submit-job/upload' --form 'config_file=@"/temp/fake_to_console.conf"'

# 上传 SQL 配置文件
curl --location 'http://127.0.0.1:8080/submit-job/upload' --form 'config_file=@"/temp/job.sql"'

# 上传配置文件，并从上一个作业最新的 checkpoint 恢复
curl --location 'http://127.0.0.1:8080/submit-job/upload?restoreMode=CHECKPOINT&restoreSourceJobId=733584788375666689' --form 'config_file=@"/temp/fake_to_console.conf"'
```
#### 响应

```json
{
    "jobId": "733584788375666689",
    "jobName": "SeaTunnel_Job"
}
```

</details>

------------------------------------------------------------------------------------------

### 批量提交作业

<details>
<summary><code>POST</code> <code><b>/submit-jobs</b></code> <code>(如果作业提交成功，返回jobId和jobName。)</code></summary>

#### 参数(在请求体中params字段中添加)

> |         参数名称         |   是否必传   |  参数类型  |               参数描述                |
> |----------------------|----------|--------|-----------------------------------|
> | jobId                | optional | string | job id                            |
> | jobName              | optional | string | job name                          |
> | isStartWithSavePoint | optional | string | if job is started with save point |
> | restoreMode          | 可选       | string | `NONE`、`SAVEPOINT` 或 `CHECKPOINT` |
> | restoreSourceJobId   | 条件必填     | string | 数字型来源作业 ID；`CHECKPOINT` 时必填，`SAVEPOINT` 可使用 `jobId` |

服务端会在提交任何作业前，预检整个批次的作业 ID、恢复参数及来源状态、dry-run 与旧版 savepoint 要求，并解密配置。这一预检失败时不会提交作业。但提交阶段不是事务：后续作业的配置或运行时故障可能导致前面的作业已运行。来源作业状态查询失败时返回带重试提示的 `500`；来源作业仍在运行时返回 `400`。



#### 请求体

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

#### 响应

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

### 停止作业

<details>
<summary><code>POST</code> <code><b>/stop-job</b></code> <code>(如果作业成功停止，返回jobId。)</code></summary>

#### 参数

| 参数名称                | 是否必传 | 参数类型 | 参数描述 |
|------------------------|----------|----------|----------|
| jobId                  | yes      | long     | 作业 ID |
| isStopWithSavePoint    | no       | boolean  | 是否通过 savepoint 方式停止作业 |
| force                  | no       | boolean  | 是否强制停止作业（忽略 isStopWithSavePoint 参数） |


#### 请求体

```json
{
    "jobId": 733584788375666689,
    "isStopWithSavePoint": false,
    "force": false
}
```

#### 响应

```json
{
"jobId": "733584788375666689"
}
```

**Notes（注意事项）：**
- 如果作业状态为 DOING_SAVEPOINT 且保存点未成功完成，在启用 force 选项时执行的强制停止操作会将作业状态设置为 CANCELED。
- 强制停止可能导致检查点数据不完整或处于不一致状态，仅应在异常或非正常情况下使用。

</details>


------------------------------------------------------------------------------------------

### 批量停止作业

<details>
<summary><code>POST</code> <code><b>/stop-jobs</b></code> <code>(如果作业成功停止，返回jobId。)</code></summary>

#### 请求体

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

#### 响应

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

### 加密配置

<details>
<summary><code>POST</code> <code><b>/encrypt-config</b></code> <code>(如果配置加密成功，则返回加密后的配置。)</code></summary>
有关自定义加密的更多信息，请参阅文档[配置-加密-解密](../../introduction/configuration/config-encryption-decryption.md).

#### 请求体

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

#### 响应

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

### 更新运行节点的tags

<details><summary><code>POST</code><code><b>/update-tags</b></code><code>使用旧版扁平 map 请求体更新当前 REST 节点的 tags</code><code>(如果更新成功，则返回"success"信息)</code></summary>


#### 更新节点tags
##### 请求体
`/update-tags` 保留旧版扁平 `Map` 契约：每个顶层 key 都是 tag 名，对应的 value 就是该 tag 的值。建议使用字符串值；为保持兼容，服务端会把非字符串值转换为字符串（null 转为空字符串），不会拒绝。嵌套对象会转换为 Java map 的字符串表示形式，不会作为对象保存。该接口不保留任何特殊 key，因此名为 `uuid` 或 `tags` 的 key 也只会作为普通 tag 存储，不会被解释为目标成员或嵌套的 tag map。请求始终作用于响应该请求的 REST 节点；如需更新指定节点，请把请求发送到该节点自己的 REST 地址。

旧版接口仍可通过 Hazelcast 成员 REST 监听端口访问，该端口不继承 Jetty 的 Basic Auth 或双向 TLS；必须把成员端口限制在可信客户端范围内。tag 更新会整体替换现有映射，并发修改可能被覆盖。

```json
{
  "tag1": "dev_1",
  "tag2": "dev_2"
}
```
##### 响应

```json
{
  "status": "success",
  "message": "update node tags done."
}
```
#### 移除节点tags
##### 请求体
发送空的扁平 `Map` 即可清空当前 REST 节点的全部 tags：

```json
{}
```
##### 响应

```json
{
  "status": "success",
  "message": "update node tags done."
}
```

#### 请求参数异常
- 如果请求参数为空

##### 响应

```json
{
    "status": "fail",
    "message": "Request body is empty."
}
```
- 如果参数不是`Map`对象
##### 响应

```json
{
  "status": "fail",
  "message": "Invalid JSON format in request body."
}
```
</details>

### 更新本地成员 tags

<details><summary><code>POST</code><code><b>/update-local-member-tags</b></code><code>校验目标成员 UUID 后更新响应该请求的 REST 节点的 tags</code><code>(如果更新成功，则返回"success"信息)</code></summary>

这是 Web UI Workers 页面使用的接口。它是新增接口：`/update-tags` 及其扁平 map 契约保持不变。

#### 认证

`/update-local-member-tags` 只在 Jetty HTTP 监听端口开放，受该端口配置的 Basic Auth 和双向 TLS 保护；Hazelcast 成员 REST 端口不提供此接口。旧版 `/update-tags` 仍可通过成员端口访问，因此必须限制该端口只允许可信客户端访问。

#### 请求体

| 字段     | 必填 | 类型   | 说明                                                                                                          |
|--------|----|------|-------------------------------------------------------------------------------------------------------------|
| `uuid` | 是  | 字符串  | 必须响应本次请求的节点的成员 UUID。可从 `/system-monitoring-information` 获取，其返回的每个集群成员都带有 `uuid` 和 `localMember` 字段。 |
| `tags` | 是  | 对象   | tag 名到字符串值的映射，会整体替换该节点当前的 tags。空对象表示清空全部 tags；非字符串值会被拒绝。                                      |

这是整个映射的后写覆盖操作。编辑前请重新读取当前 tags；读取后其他人的修改可能会被覆盖。

```json
{
  "uuid": "4f1c8c53-8d9f-4f5c-b9cc-278f3bbd2d2a",
  "tags": {
    "tag1": "dev_1",
    "tag2": "dev_2"
  }
}
```

清空该节点的全部 tags：

```json
{
  "uuid": "4f1c8c53-8d9f-4f5c-b9cc-278f3bbd2d2a",
  "tags": {}
}
```

#### 响应

```json
{
  "status": "success",
  "message": "update node tags done."
}
```

#### 请求参数异常

以下错误均以 HTTP `400` 返回。REST 公共异常过滤器会在 `message` 前加上异常类名，因此实际文本为 `IllegalArgumentException: <说明>`。

| 场景                                  | `message`                                                           |
|-------------------------------------|---------------------------------------------------------------------|
| 请求体为空                               | `IllegalArgumentException: Request body is empty.`                                            |
| 请求体不是 JSON 对象                       | `IllegalArgumentException: Invalid JSON format in request body.`                              |
| 缺少 `uuid`，或 `uuid` 与响应请求的节点不一致      | `IllegalArgumentException: Target member uuid must match the REST node serving this request.` |
| 缺少 `tags`，或 `tags` 不是 JSON 对象       | `IllegalArgumentException: The tags field must be an object.`                                 |
| `tags` 中存在非字符串值                     | `IllegalArgumentException: Tag values must be strings.`                                        |

```json
{
  "status": "fail",
  "message": "IllegalArgumentException: Target member uuid must match the REST node serving this request."
}
```

#### 限制

UUID 校验只针对响应请求的节点。如果 REST 地址是一个前置多个 master 的负载均衡或反向代理，那么只有恰好响应本次请求的成员可以被更新，针对其他成员的请求都会以 UUID 不匹配错误被拒绝。请改为直接向目标成员自己的 REST 地址发送请求。
</details>


------------------------------------------------------------------------------------------

### 获取所有节点日志内容

<details>
 <summary><code>GET</code> <code><b>/logs/:jobId</b></code> <code>(返回日志列表。)</code></summary>

#### 请求参数

> |         参数名称         |   是否必传   |  参数类型  |               参数描述                |
> |----------------------|----------|--------|-----------------------------------|
> | jobId                | optional | string | job id，作为路径片段 `/logs/{jobId}` 追加 |

当`jobId`省略时，返回所有节点的日志信息，否则返回指定`jobId`在所有节点的的日志列表。

#### 响应

返回请求节点的日志列表、内容

#### 返回所有日志文件列表

如果你想先查看日志列表，可以通过`GET`请求获取日志列表，`http://localhost:8080/logs?format=json`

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

当前支持的格式有`json`和`html`，默认为`html`。

<a id="log-response-size-limit"></a>

#### 响应大小限制

该限制只作用于文件内容响应，不影响日志列表。活动日志和 `seatunnel.log.*` 等滚动日志均按 UTF-8 解码。
如果日志布局使用其它平台编码，请将其 `layout.charset` 配置为 `UTF-8`。自带的 Log4j2 示例按 100 MB 滚动文件，
因此默认 64 MB 响应上限也可能截断滚动后的日志文件。截断提示本身不计入文件内容的大小上限。

读取日志文件时最多返回 `seatunnel.engine.http.log-response-max-size-mb` 大小的内容（默认 64 MB）。
超过该限制的日志文件只返回末尾 `log-response-max-size-mb` 的内容——对长时间运行的作业来说，日志末尾
才是解释问题的部分。

被截断的响应会以一行提示开头，写明实际保留的字节数和同一次读取开始时记录的文件大小，避免把不完整的日志当成完整日志：

```
[SeaTunnel] Log truncated: returning 67108792 bytes from the tail of 3435973836 bytes (file size at read start). A partial first line is omitted when possible; an oversized single line returns a UTF-8-safe partial tail. Raise seatunnel.engine.http.log-response-max-size-mb, or set it to 0 for no limit, to return more.
```

正文从截断点之后的第一个完整行开始，因此实际返回会略小于该限制；如果单行长度本身就超过限制，则没有可
对齐的换行，正文从第一个完整字符开始。

把该项设为 `0` 可恢复不限制读取，但要注意此时单个请求需要把整个多 GB 的日志文件放进节点堆内存。


#### 例子

获取所有节点jobId为`733584788375666689`的日志信息：`http://localhost:8080/logs/733584788375666689`
获取所有节点日志列表：`http://localhost:8080/logs`
获取所有节点日志列表以JSON格式返回：`http://localhost:8080/logs?format=json`
获取日志文件内容：`http://localhost:8080/logs/job-898380162133917698.log`


</details>


### 获取单节点日志内容

<details>
 <summary><code>GET</code> <code><b>/log</b></code> <code>(返回日志列表。)</code></summary>

#### 响应

返回请求节点的日志列表

#### 例子

获取当前节点的日志列表：`http://localhost:8080/log`
获取日志文件内容：`http://localhost:8080/log/job-898380162133917698.log`

日志内容同样受 `seatunnel.engine.http.log-response-max-size-mb` 限制，规则与上面的全节点接口一致。

</details>

------------------------------------------------------------------------------------------

### 查看与修改日志级别

通过这些接口修改的日志级别属于运行时覆盖：立即生效、仅作用于单个节点、节点重启后丢失。需要在重启后依然
生效的级别请写入 `config/log4j2.properties`，参见 [日志](logging.md)。

根 logger 的名字是 `root`。

<details>
 <summary><code>GET</code> <code><b>/loggers</b></code> <code>(返回当前生效配置中的 logger 列表。)</code></summary>

#### 请求参数

> |     参数名      |   是否必填   |  类型   |                                   描述                                    |
> |----------------|--------------|---------|---------------------------------------------------------------------------|
> | scope          |   optional   | string  | `node`（默认）只处理接收请求的节点，`cluster` 会请求集群中的每个节点         |

#### 响应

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

`origin` 表示当前级别的来源：`file` 表示来自 log4j2 配置文件，`runtime-override` 表示通过日志级别接口
设置。只有当被覆盖的 logger 同时也在配置文件中配置过时才会返回 `fileLevel`，它就是 `DELETE` 会恢复的级别。

使用 `?scope=cluster` 时每个节点返回一条记录：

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

所有节点都返回结果时 `status` 为 `SUCCESS`，部分节点失败时为 `PARTIAL_FAILURE`，全部失败时为
`FAILURE`；失败的节点会带上自己的 `status` 与 `error`。集群请求按各节点实际绑定的 REST HTTP 端口访问，
包括通过 `enable-dynamic-port` 选择了其它端口的节点。各节点都需要启用 HTTP，且其端口可访问。

</details>

<details>
 <summary><code>GET</code> <code><b>/loggers/:name</b></code> <code>(返回单个 logger 的生效级别。)</code></summary>

#### 响应

级别通过最近的已配置父级 logger 解析，因此也可以查询本身没有被配置的 logger。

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
 <summary><code>POST</code> <code><b>/loggers/:name</b></code> <code>(修改单个 logger 的级别。)</code></summary>

#### 请求参数

> |     参数名      |   是否必填   |  类型   |                                   描述                                    |
> |----------------|--------------|---------|---------------------------------------------------------------------------|
> | level          |   optional   | string  | `OFF`、`FATAL`、`ERROR`、`WARN`、`INFO`、`DEBUG`、`TRACE` 或 `ALL`，不区分大小写；也可以放在请求体中 |
> | scope          |   optional   | string  | `node`（默认）只修改接收请求的节点，`cluster` 会修改集群中的每个节点        |

#### 请求体

```json
{
  "level": "DEBUG"
}
```

#### 响应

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

未知级别不会被当作已生效处理，而是返回 `400` 并列出所有合法级别。每次修改都会在节点日志中输出一行 `INFO`
记录，包含 logger 名、修改前后的级别、作用范围以及调用方地址。

#### 例子

把单个节点上的 JDBC 连接器调整为 `DEBUG`：
`curl -X POST 'http://localhost:8080/loggers/org.apache.seatunnel.connectors.seatunnel.jdbc?level=DEBUG'`

在集群的每个节点上调整：
`curl -X POST 'http://localhost:8080/loggers/org.apache.seatunnel.connectors.seatunnel.jdbc?level=DEBUG&scope=cluster'`

</details>

<details>
 <summary><code>DELETE</code> <code><b>/loggers/:name</b></code> <code>(撤销运行时覆盖。)</code></summary>

#### 请求参数

> |     参数名      |   是否必填   |  类型   |                                   描述                                    |
> |----------------|--------------|---------|---------------------------------------------------------------------------|
> | scope          |   optional   | string  | `node`（默认）只撤销接收请求的节点，`cluster` 会撤销集群中的每个节点        |

#### 响应

logger 会恢复到首次被覆盖之前的状态：配置文件中配置的级别，或者在配置文件没有配置它时恢复为从父级 logger
继承的级别。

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

如果该 logger 从未通过接口被覆盖过，`status` 为 `NO_OVERRIDE`，此时不做任何修改。

</details>

### 获取节点指标信息

<details>
 <summary>
    <code>GET</code> <code><b>/metrics</b></code>  
    <code>GET</code> <code><b>/openmetrics</b></code>
</summary>
你需要先打开`Telemetry`才能获取集群指标信息。否则将返回空信息。

更多关于`Telemetry`的信息可以在[Telemetry](telemetry.md)文档中找到。

</details>

### 获取 HTTP 服务状态

<details>
 <summary><code>GET</code> <code><b>/http-service/status</b></code> <code>(返回当前节点 HTTP 服务运行状态。)</code></summary>

#### 响应

返回当前节点 HTTP 服务开关、配置端口、实际监听端口、上下文路径和认证模式。
接口不会返回密码、用户名、keystore 路径、truststore 路径等敏感值。
该接口与其他所有 REST 接口注册在同一个 servlet context 上，因此受相同的 basic 认证和双向 TLS 配置保护。

| 字段                    | 类型  | 说明                                                                                              |
|-----------------------|-----|-------------------------------------------------------------------------------------------------|
| `httpEnabled`         | 布尔  | 当前节点是否启用了 REST 服务（`http.enable-http`）。                                                           |
| `httpsEnabled`        | 布尔  | 当前节点是否启用了 HTTPS（`http.enable-https`）。                                                           |
| `contextPath`         | 字符串 | REST 接口所在的上下文路径；未配置时为 `/`。                                                                      |
| `configuredHttpPort`  | 数字  | 配置中的 HTTP 端口（`http.port`，默认 `8080`）。                                                            |
| `configuredHttpsPort` | 数字  | 配置中的 HTTPS 端口（`http.https-port`，默认 `8443`）。                                                     |
| `httpPort`            | 数字  | 当前 HTTP connector 实际绑定的端口。启用动态端口时可能与 `configuredHttpPort` 不同；没有活动的 HTTP connector 时等于配置端口。      |
| `httpsPort`           | 数字  | 当前 HTTPS connector 实际绑定的端口，回退规则与 `httpPort` 相同。                                                 |
| `dynamicPortEnabled`  | 布尔  | 配置端口被占用时是否允许自动选择下一个可用端口（`http.enable-dynamic-port`）。                                            |
| `portRange`           | 数字  | 启用动态端口时搜索的端口范围大小（`http.port-range`）。                                                            |
| `basicAuthEnabled`    | 布尔  | 当前节点是否强制 HTTP basic 认证。                                                                          |
| `mutualTlsEnabled`    | 布尔  | 当前 HTTPS connector 是否要求客户端证书。该值反映实际生效的 TLS 上下文，而不只是是否配置了 truststore。                            |

#### 响应示例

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

### 获取作业 Checkpoint 概览

<details>
 <summary><code>GET</code> <code><b>/jobs/checkpoints/:jobId</b></code> <code>(返回指定作业下所有 Pipeline 的 Checkpoint 概览。)</code></summary>

#### 参数

路径参数 `jobId`：必填，作业 ID。

#### 响应示例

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

#### 字段说明

| 字段 | 描述 |
| --- | --- |
| `jobId` | 作业 ID。 |
| `generatedAt` | 本次响应生成的时间（毫秒时间戳），取自提供该响应的成员节点时钟。始终存在，即使没有可报告的概览。计算 `inProgress` checkpoint 已运行多久时请用它而不是 `updatedAt`：用该值减去 checkpoint 的 `triggerTimestamp`。该相减假定各成员节点时钟已通过 NTP 同步：当 master 不可达时请求会由其他成员提供服务，因此两个时间戳可能来自不同节点。 |
| `updatedAt` | 概览最近一次被写入的时间（毫秒时间戳），即最近一次 checkpoint 事件（触发、确认、完成、失败或恢复）的时间。checkpoint 仅在等待时它**不会**前进，因此它不是响应时间戳，不能用来计算进行中 checkpoint 的年龄。当监控服务没有该作业的记录时该字段不存在。 |
| `pipelines` | pipeline 统计列表。 |
| `pipelines[].pipelineId` | pipeline ID。 |
| `pipelines[].counts.triggered/completed/failed/inProgress/restored` | Checkpoint 统计：<br/>- `triggered`：自作业启动以来触发次数。<br/>- `completed`：成功完成次数。<br/>- `failed`：失败次数。<br/>- `inProgress`：当前正在执行的 checkpoint 数量。<br/>- `restored`：触发恢复（包括 savepoint 恢复）的次数。 |
| `pipelines[].latestCompleted/latestFailed/latestSavepoint` | 最近一次成功/失败/保存点 checkpoint 元信息（字段同“Checkpoint 信息字段”表）。 |
| `pipelines[].inProgress` | 进行中的 checkpoint 列表，如下所示：<br/>- `checkpointId`：当前执行中的 checkpoint 编号。<br/>- `checkpointType`：类型（普通 checkpoint、savepoint 等）。<br/>- `triggerTimestamp`：该 checkpoint 触发时间（毫秒）。<br/>- `acknowledged`：已完成 ACK 的 subtask 数。<br/>- `total`：该 pipeline 中需要 ACK 的 subtask 总数。 |
| `pipelines[].history` | 环形缓冲中的历史记录（默认保留 32 条），每条包含 `pipelineId` 和对应的 checkpoint 元信息，按触发时间倒序。 |

Checkpoint 信息字段：

| 字段 | 描述                                      |
| --- |-----------------------------------------|
| `checkpointId` | checkpoint 编号。                          |
| `checkpointType` | checkpoint 类型。                          |
| `status` | 状态：`COMPLETED` / `FAILED` / `CANCELED`。 |
| `triggerTimestamp` | 触发时间（毫秒）。                               |
| `completedTimestamp` | 完成时间（毫秒，成功时存在）。                         |
| `durationMillis` | 耗时（毫秒）。                                 |
| `stateSize` | 状态大小（字节）。                               |
| `failureReason` | 失败/取消原因，可能为空。                           |

### 获取作业 Checkpoint 历史

<details>
 <summary><code>GET</code> <code><b>/jobs/checkpoints/history/:jobId</b></code> <code>(返回作业的 Checkpoint 历史记录。)</code></summary>

#### 参数

| 参数 | 说明 |
| --- | --- |
| `jobId` | 必填，作业 ID。 |
| `pipelineId` | 可选，按 pipeline 过滤。 |
| `limit` | 可选，限制返回条数，默认 20。 |
| `status` | 可选，支持 `COMPLETED`、`FAILED`、`CANCELED`。 |

#### 响应示例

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

#### 字段说明

| 字段 | 说明 |
| --- | --- |
| `pipelineId` | 该记录所属的 pipeline ID。 |
| `checkpoint` | 上文所述的 Checkpoint 元数据。 |

------------------------------------------------------------------------------------------

### 获取作业实时可观测性指标（内存时序，realtime）

> 该组接口用于 Web UI 的“实时指标”展示，不依赖 Telemetry，不会落盘，只保留最近 N 分钟的内存 bucket。
>
> 配置与指标口径详见：[实时可观测性](realtime-observability.md)。

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs</b></code> <code>(列出当前运行作业的 realtime 指标开关与窗口信息)</code></summary>

#### 响应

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

`collector` 对象反映 Master 上 realtime 采集器的运行状态（轮询间隔、最近一次采集的时间点以及失败计数）。

</details>

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs/{'{'}jobId{'}'}/vertices?windowMs=600000</b></code> <code>(返回 vertex 维度时序：Source/Transform/Sink)</code></summary>

#### 参数

> | 参数名称 | 是否必传 | 参数类型 | 描述 |
> |---|---|---|---|
> | windowMs | 否 | long | 查询窗口（毫秒），默认 3 分钟，最大 10 分钟（超过会被截断为 10 分钟） |

#### 响应（结构）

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

> 说明：
> - ratio 类指标范围为 `0~1`（UI 可显示为百分比）。
> - 对于非 Source/Transform/Sink 类型的 vertex，相应字段可能为 0。

</details>

<details>
 <summary><code>GET</code> <code><b>/metrics/realtime/jobs/{'{'}jobId{'}'}/edges?windowMs=600000</b></code> <code>(返回 queue/edge 维度时序：下游等待占比 + 队列填充率)</code></summary>

#### 参数

> | 参数名称 | 是否必传 | 参数类型 | 描述 |
> |---|---|---|---|
> | windowMs | 否 | long | 查询窗口（毫秒），默认 3 分钟，最大 10 分钟（超过会被截断为 10 分钟） |

#### 响应（结构）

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

### 暂停、恢复或删除作业

目前没有专门的 `pause`（暂停）、`resume`（恢复）或 `delete`（删除）接口，可以通过已有的作业接口达到同样的效果：

| 目标                       | 方法                                                                                                                                                       |
|---------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| 暂停一个正在运行的作业（先停止，之后再恢复） | 调用 [`/stop-job`](#停止作业)，并设置 `isStopWithSavePoint: true`。作业会停止运行，同时会保存一个当前状态的 savepoint。                                                                    |
| 恢复一个已暂停的作业               | 再次调用 [`/submit-job`](#提交作业)，设置 `restoreMode=SAVEPOINT`、`restoreSourceJobId=<stopped-job-id>` 并传入相同的作业配置。作业会基于该来源作业最近一次的 savepoint 恢复。仍支持使用相同 `jobId` 加 `isStartWithSavePoint: true` 的旧契约。                                |
| 删除一个作业                   | 没有专门的删除接口。如果作业仍在运行，先通过 [`/stop-job`](#停止作业) 停止它；作业进入结束状态后，其记录会在 `history-job-expire-minutes`（默认 1440 分钟）到期后自动清理，参见[历史作业过期配置](separated-cluster-deployment.md#44-历史作业过期配置)。 |

**注意：** `CHECKPOINT` 必须提供 `restoreSourceJobId`；`SAVEPOINT` 省略此参数时可使用 `jobId`。`isStartWithSavePoint: true` 仍是旧的快捷方式，必须提供 `jobId`；不提供 `jobId` 会导致请求失败，报错信息为
`Please provide jobId when start with save point.`

**恢复保护：** 显式恢复请求和旧版 `isStartWithSavePoint=true` 请求都会检查来源作业。如果已知来源作业
尚未进入结束状态（`FINISHED`、`FAILED`、`CANCELED` 或 `SAVEPOINT_DONE`），请求会以 HTTP `400` 被拒绝，例如
`restoreSourceJobId=42 is still RUNNING; stop or cancel the source job before restoring from its checkpoint state`。
请先停止、执行 savepoint 停止或取消来源作业，等待作业进入结束状态后再重试。如果来源作业的 checkpoint 或
savepoint 状态已经被清理，提交会失败并返回
`No checkpoint found for jobId=..., restoreMode=..., restoreSourceJobId=...`。
