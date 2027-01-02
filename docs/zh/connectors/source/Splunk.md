import ChangeLog from '../changelog/connector-http-splunk.md';

# Http-Splunk Source Connector

## 描述

`Http-Splunk` 连接器允许通过 HTTP Source 模式批量读取 Splunk REST API 端点的数据。它使用基于 Token 的认证，并支持通过 POST 请求访问同步搜索导出端点。

## 主要特性

* 基于 HTTP 从 Splunk REST API（`/services/search/v2/jobs/export`）摄取数据
* 通过 `Authorization` 请求头进行基于 Token 的认证
* 使用表单编码（form-urlencoded）参数映射搜索查询与输出格式
* 内存保护机制（`max_response_size_bytes`），在大数据量导出时保护 Worker 堆内存

## 选项

| 名称 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| url | String | 是 | - | Splunk REST API 搜索导出 URL（`/services/search/v2/jobs/export`） |
| api_key | String | 是 | - | Splunk 认证 Token（例如 `Splunk <token>`） |
| method | String | 否 | `POST` | HTTP 请求方法 |
| keep_params_as_form | Boolean | 否 | `true` | 以表单编码（form urlencoded）形式传递参数 |
| max_response_size_bytes | Long | 否 | `20971520` | 允许的最大 HTTP 响应大小（字节），超过后快速失败，以避免大数据量导出时内存无限增长。 |
| params | Map | 否 | - | 请求参数，例如 `search` 和 `output_mode`。该选项不会被校验为必填，但要得到有意义的导出结果需要提供 `search` 参数；`output_mode` 未配置时默认为 `json`。 |
| poll_interval_millis | int | 否 | - | 流模式下的请求间隔，单位毫秒。 |
| retry | int | 否 | - | 请求出现 `IOException` 时的最大重试次数。 |
| retry_backoff_multiplier_ms | int | 否 | `100` | 重试退避时间倍数，单位毫秒。 |
| retry_backoff_max_ms | int | 否 | `10000` | 最大重试退避时间，单位毫秒。 |
| json_filed_missed_return_null | boolean | 否 | `false` | `json_field` 中配置的字段缺失时，是否返回 `null`。 |
| enable_multi_lines | boolean | 否 | `false` | 会被接受但不生效：无论该选项如何配置，`SplunkSourceParameter` 始终开启按行拆分。 |
| connect_timeout_ms | int | 否 | `12000` | HTTP 连接超时时间，单位毫秒。 |
| socket_timeout_ms | int | 否 | `60000` | HTTP socket（读取）超时时间，单位毫秒。 |

> 注意：不要通过 `body` 传递查询语句。HTTP 客户端会把非空 `body` 包装成 `application/json` 提交，Splunk 导出端点会拒绝这种请求；`search`/`output_mode` 必须通过 `params` 以 URL 编码表单字段的形式提供。

## 示例配置

```hocon
source {
  Splunk {
    url = "https://your-splunk-instance:8089/services/search/v2/jobs/export"
    api_key = "Splunk your_splunk_auth_token"
    method = "POST"
    keep_params_as_form = true
    max_response_size_bytes = 20971520
    params {
      search = "search index=_internal | head 10"
      output_mode = "json"
    }
    plugin_output = "splunk_data"
  }
}
```

## 大数据量导出与内存注意事项

Splunk 的导出端点可能返回任意大的结果集。由于该连接器会将完整响应缓冲在内存中，并通过中间字符串表示进行解析，导出时的峰值内存占用约为原始响应大小的数倍（约 2x–3x）。

* **默认限制：** `max_response_size_bytes` 选项默认为 **20MB**（`20971520` 字节）。
* **Worker 堆内存规划：** 请确保 Worker 容器/JVM 堆内存相对于该限制进行了合理的规划。如果您的搜索返回大量数据，请使用 Splunk 的 `earliest`/`latest` 参数缩小搜索时间窗口，或使用更小的 `head` 限制。
* **调优：** 只有在确认集群 Worker 有足够的堆内存余量可以安全承受更大导出的内存放大倍数后，才调整 `max_response_size_bytes`。

## 开箱即用作业示例

下面的作业完整可跑：执行一次 Splunk 搜索导出（`index=_internal | head 10`），并把返回的每一行数据打印到 SeaTunnel 日志。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-http-splunk
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/splunk-to-console.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Splunk {
    url = "https://your-splunk-instance:8089/services/search/v2/jobs/export"
    api_key = "Splunk your_splunk_auth_token"
    method = "POST"
    keep_params_as_form = true
    max_response_size_bytes = 20971520
    params {
      search = "search index=_internal | head 10"
      output_mode = "json"
    }
  }
}

sink {
  Console {}
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/splunk-to-console.conf -m local
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，其上方会逐行打印相关数据。

<ChangeLog />
