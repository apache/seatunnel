---
sidebar_position: 5
---

# REST API 作业生命周期手册

## 概述

本手册是 [REST API v2 参考文档](rest-api-v2.md) 的实践补充，提供管理完整作业生命周期的操作食谱：
提交、监控、停止、取消、保存点以及恢复。同时涵盖认证、性能注意事项和常见错误。

---

## 1. 前置条件

在 `seatunnel.yaml` 中启用 REST API：

```yaml
seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
      enable-dynamic-port: true
      port-range: 100
```

以下所有示例均使用 `http://<master>:8080`，请替换为实际的 Master 节点地址和端口。

---

## 2. 作业提交

### 2.1 通过 JSON 提交作业

```bash
curl -X POST http://<master>:8080/submit-job \
  -H "Content-Type: application/json" \
  -d @job.json
```

最小 `job.json` 结构示例：

```json
{
  "env": {
    "job.name": "my-cdc-job",
    "job.mode": "STREAMING",
    "checkpoint.interval": 30000
  },
  "source": [
    {
      "plugin_name": "MySQL-CDC",
      "plugin_output": "mysql_cdc_result",
      "base-url": "jdbc:mysql://localhost:3306/mydb",
      "username": "cdc_user",
      "password": "password",
      "database-names": ["mydb"],
      "table-names": ["mydb.orders"],
      "startup.mode": "initial",
      "server-id": "5400-5404"
    }
  ],
  "transform": [],
  "sink": [
    {
      "plugin_name": "Console",
      "plugin_input": ["mysql_cdc_result"]
    }
  ]
}
```

### 2.2 提交含多个 Transform 的作业（JSON 格式）

```json
{
  "env": {
    "job.name": "etl-with-transforms",
    "job.mode": "BATCH"
  },
  "source": [
    {
      "plugin_name": "FakeSource",
      "plugin_output": "fake",
      "row.num": 100,
      "schema": {
        "fields": {
          "id": "int",
          "name": "string",
          "amount": "double"
        }
      }
    }
  ],
  "transform": [
    {
      "plugin_name": "FieldMapper",
      "plugin_input": ["fake"],
      "plugin_output": "after_field_map",
      "field_mapper": {
        "id": "user_id",
        "name": "user_name"
      }
    },
    {
      "plugin_name": "Filter",
      "plugin_input": ["after_field_map"],
      "plugin_output": "filtered",
      "fields": ["user_id", "user_name", "amount"]
    }
  ],
  "sink": [
    {
      "plugin_name": "Console",
      "plugin_input": ["filtered"]
    }
  ]
}
```

### 2.3 提交响应

提交成功返回：

```json
{
  "jobId": "733584788375093248",
  "jobName": "my-cdc-job"
}
```

请保存 `jobId`，后续所有生命周期操作都需要它。

---

## 3. 作业状态查询

### 3.1 查询单个运行中作业

```bash
curl http://<master>:8080/job-info/<jobId>
```

响应字段说明：

| 字段 | 描述 |
|---|---|
| `jobId` | 作业唯一标识 |
| `jobName` | 作业名称 |
| `jobStatus` | `RUNNING`、`FINISHED`、`FAILED`、`CANCELED` |
| `envOptions` | 生效的 env 配置 |
| `createTime` | 作业创建时间戳（服务端本地时间，不带时区偏移） |
| `createTimeMillis` | 与 `createTime` 表示同一时刻，单位 epoch 毫秒，计算耗时请使用该字段 |
| `jobDag` | DAG 拓扑结构 |
| `metrics` | Source / Sink 吞吐量计数器 |

如果终态响应没有结束时间，Engine UI 会保留最后一次收到的终态，每隔 5 秒重新查询一次，最多查询 3 次，以获取用于计算耗时的结束时间。
请求暂时失败或返回旧状态也会计入查询次数。如果最终仍未获得结束时间，耗时栏保持空白。

### 3.2 查询所有运行中作业

```bash
curl "http://<master>:8080/running-jobs?page=1&rows=10"
```

### 3.3 查询已完成的作业列表

```bash
curl "http://<master>:8080/finished-jobs/FINISHED?page=1&rows=10"
```

通过 `state` 路径参数筛选已完成作业，例如 `FINISHED`、`FAILED`、`CANCELED`
或 `SAVEPOINT_DONE`。

### 3.4 仅查询作业指标

```bash
curl http://<master>:8080/job-info/<jobId>
```

关键指标字段：

| 指标 | 含义 |
|---|---|
| `SourceReceivedCount` | 从 Source 读取的总行数 |
| `SinkWriteCount` | 写入 Sink 的总行数 |
| `SourceReceivedQPS` | 当前读取吞吐量（行/秒）|
| `SinkWriteQPS` | 当前写入吞吐量（行/秒）|

计数器由每个管道当前一次执行上报。故障转移后管道被恢复（或失败后重试）时，新一次执行会从零开始计数，
不再累计失败执行残留的数值，批作业和流作业均如此。恢复过程中恰好在途的 worker 上报，最多可能在毫秒级
窗口内携带一次旧数值。

---

## 4. 查询作业日志

```bash
# 列出所有节点上文件名匹配该 jobId 的日志文件（返回 node/logName/logLink 列表），
# 可通过返回的 logLink 获取日志文件内容
curl "http://<master>:8080/logs/<jobId>"
```

对于日志文件分散在各 Worker 节点的大规模部署，建议直接访问 Worker 节点的 REST 端口，
或配置集中式日志系统（参见 [日志配置](logging.md)）。

---

## 5. 停止、取消与保存点语义

### 操作语义对比

| 操作 | 行为 | 状态保留 | 是否可恢复 |
|---|---|---|---|
| `stop`（优雅停止）| 等待在途数据刷写完毕 | 停止时刻的 Checkpoint | 是，通过 `--restore` |
| `stop-with-savepoint` | 优雅停止 + 写入显式 Savepoint | 完整 Savepoint | 是，通过 `--restore` |
| `cancel`（强制终止）| 立即终止 | 不写入新状态 | 仅从上次 Checkpoint 恢复 |

### 5.1 优雅停止（不创建 Savepoint）

```bash
curl -X POST "http://<master>:8080/stop-job" \
  -H "Content-Type: application/json" \
  -d '{"jobId": "733584788375093248", "isStopWithSavePoint": false}'
```

### 5.2 停止并创建 Savepoint

```bash
curl -X POST "http://<master>:8080/stop-job" \
  -H "Content-Type: application/json" \
  -d '{"jobId": "733584788375093248", "isStopWithSavePoint": true}'
```

Savepoint 会写入所配置的 checkpoint 存储（参见所用集群的 checkpoint 存储配置）。`/job-info/:jobId` 的响应中没有 `savepointPath` 字段；
如需稍后恢复，请使用 `restoreMode=SAVEPOINT`（配合 `restoreSourceJobId`）重新提交，引擎会自动
选取该作业最新的 Savepoint。完整请求示例见 6.2 节。

### 5.3 强制取消

```bash
curl -X POST "http://<master>:8080/stop-job" \
  -H "Content-Type: application/json" \
  -d '{"jobId": "733584788375093248", "isStopWithSavePoint": false, "force": true}'
```

---

## 6. 作业恢复与重启

### 6.1 从最新 Checkpoint 恢复

重新提交作业时，指定 `restoreMode=CHECKPOINT`，并通过 `restoreSourceJobId` 指定需要恢复作业的JobId.

```bash
curl -X POST "http://<master>:8080/submit-job?restoreMode=CHECKPOINT&restoreSourceJobId=733584788375093248" \
  -H "Content-Type: application/json" \
  -d '{
    "env": {
      "job.name": "my-cdc-job-restored",
      "job.mode": "STREAMING",
      "checkpoint.interval": 30000,
      "checkpoint.retain-after-job-cancelled": true
    },
    "source": [ ... ],
    "sink": [ ... ]
  }'
```

同样的 `restoreMode` 和 `restoreSourceJobId` 查询参数也适用于[上传配置文件的接口](rest-api-v2.md#提交作业来源上传配置文件)——
如果提交的是配置文件而不是 JSON 请求体，两个接口共享同一套恢复处理逻辑：

```bash
curl --location 'http://<master>:8080/submit-job/upload?restoreMode=CHECKPOINT&restoreSourceJobId=733584788375093248' \
  --form 'config_file=@"/temp/my-cdc-job.conf"'
```

如果 `restoreSourceJobId` 对应的 Checkpoint 数据不存在、已被清理或不兼容，提交会直接失败。

如果希望已取消(Canceled)作业仍可从 Checkpoint 恢复，需要通过以下两种方式之一保留作业执行时的Checkpoint 数据。

1. 在 `seatunnel.yaml` 中配置集群默认值, 全局配置，对所有作业生效:

```yaml
seatunnel:
  engine:
    checkpoint:
      retain-after-job-cancelled: true
```

2. 在 REST 请求体中配置作业级 `env` 覆盖, 仅对当前作业生效:

```json
{
  "env": {
    "job.name": "my-cdc-job-restored",
    "job.mode": "STREAMING",
    "checkpoint.interval": 30000,
    "checkpoint.retain-after-job-cancelled": true
  },
  "source": [ ... ],
  "sink": [ ... ]
}
```

该配置默认值为 `false`。如果集群配置和作业 `env` 都未开启该选项，则已取消作业默认仍会清理
Checkpoint 数据；如果两者同时存在，则作业级 `env` 配置优先。

### 6.2 从最新 Savepoint 恢复

```bash
curl -X POST "http://<master>:8080/submit-job?restoreMode=SAVEPOINT&restoreSourceJobId=733584788375093248" \
  -H "Content-Type: application/json" \
  -d '{
    "env": {
      "job.name": "my-cdc-job-restored",
      "job.mode": "STREAMING",
      "checkpoint.interval": 30000
    },
    "source": [ ... ],
    "sink": [ ... ]
  }'
```

### 6.3 从显式 Savepoint 路径恢复

REST API 不支持指定具体的 Savepoint 路径进行恢复。不存在 `restore.mode` 或 `savepoint.path` 之类的
env 选项；恢复行为只由请求参数 `restoreMode` 和 `restoreSourceJobId` 控制，并且
`restoreMode=SAVEPOINT` 总是选取所引用作业**最新**的 Savepoint（按 pipeline 取 checkpoint id 最高的那
个）。REST API 没有选择更早 Savepoint 的受支持方式。恢复来源也可由 CLI 的 `--restore` /
`--restore-with-checkpoint` 参数指定。

---

## 7. 认证与授权

开启 Basic Auth 后（参见 [安全配置](security.md)），所有 REST API 请求必须携带配置的用户名和密码。

### Basic Auth 示例

```bash
curl -u admin:password "http://<master>:8080/running-jobs?page=1&rows=10"
```

---

## 8. REST API 性能注意事项

### 已完成作业过多导致 job-info 查询变慢

当 `finished-job-state` IMap 条目增多（数千条）时，`/running-jobs` 和 `/finished-jobs/:state` 端点
可能变慢，因为它们需要全量扫描所有条目。

**缓解措施：**

1. 缩短 `history-job-expire-minutes`，减少保留窗口
2. 避免高频轮询 finished-jobs 端点；在监控层缓存结果
3. 在看板中直接按 `jobId` 查询，而非列出全部作业

### 并发提交速率

REST API 在 Hazelcast 执行器池中同步处理提交请求。对于批量提交场景（一次导入数百个作业），
建议将提交频率限制在每秒 10–20 个，避免 Master 节点过载。

### 动态端口分配

若 `enable-dynamic-port: true`，不同 Master 节点可能使用不同端口。可通过 REST API overview
端点从可访问的 Master 查看当前集群状态：

```bash
# 从可访问的 Master 查看集群状态
curl http://<master>:8080/overview | \
  python3 -c "import sys,json; print(json.load(sys.stdin))"
```

---

## 9. 常见错误与故障排查

| 错误 | 原因 | 修复方法 |
|---|---|---|
| 任意端点返回 `HTTP 404` | REST API 未启用或端口不对 | 设置 `enable-http: true` 并检查端口 |
| `Connection refused` | Master 未启动或防火墙拦截 | 确认 Master 进程在运行；检查防火墙 |
| `job-info` 返回 `found: false`（或无状态的 200） | id 不存在，或作业已从已完成作业历史中过期 | 按预期终态改用 `/finished-jobs/:state` 查询 |
| 提交返回 `400 Bad Request` | JSON 格式错误或缺少必填字段 | 验证 JSON；检查 `plugin_name` 拼写 |
| `The job id ... has already been submitted and is not starting with a savepoint` | 使用固定 `job.id` 重复提交，而该 ID 的历史记录仍被保留（取消作业不会清除） | 换一个新的 `job.id` 重新提交作业；或按文档中的 Savepoint/恢复流程有意地进行恢复 |
| `Unauthorized 401` | 已启用 Basic Auth 但未提供凭据 | 添加 `-u user:pass` |
| 恢复失败，Checkpoint 数据缺失或不兼容 | `restoreSourceJobId` 对应的 Checkpoint 数据已被清理或不兼容 | 检查 Checkpoint 存储内容及 `history-job-expire-minutes` 保留时间；REST API 无法指定自定义 Savepoint 路径 |

---

## 参考

- [REST API v2 参考文档](rest-api-v2.md)
- [REST API v1 参考文档](rest-api-v1.md)
- [安全配置](security.md)
- [Checkpoint 存储](checkpoint-storage.md)
- [CDC 流水线架构](../../architecture/cdc-pipeline-architecture.md)
