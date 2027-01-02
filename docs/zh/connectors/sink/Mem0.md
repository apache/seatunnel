import ChangeLog from '../changelog/connector-mem0.md';

# Mem0

Mem0 Sink 将 SeaTunnel 行写入托管版 Mem0 Platform V3 异步添加接口。第一阶段
只支持 `ADD`。只有接口返回有效 JSON 对象且 `event_id` 为非空白字符串时才确认该行；这表示“已接受的至少一次
投递”，不代表 Mem0 异步处理已经完成。

成功状态下的响应格式无效时，写入失败，不进入连接器的 HTTP 状态重试循环。
诊断信息不包含响应正文或 JSON 解析异常原因链。

## Sink 选项

| 名称             | 类型   | 是否必填 | 默认值                 | 描述                                                                                     |
|------------------|--------|----------|------------------------|------------------------------------------------------------------------------------------|
| api_key          | String | 是       | -                      | Mem0 Platform API Key，以 `Authorization: Token <api_key>` 发送。                          |
| api_base_url     | String | 否       | `https://api.mem0.ai`  | Mem0 Platform V3 API 基础地址。                                                          |
| messages_field   | String | 是       | -                      | 保存 messages 载荷的行字段，必须解析为数组。                                             |
| user_id_field    | String | 否       | -                      | 映射到 Mem0 `user_id` 的行字段。                                                         |
| agent_id_field   | String | 否       | -                      | 映射到 Mem0 `agent_id` 的行字段。                                                        |
| app_id_field     | String | 否       | -                      | 映射到 Mem0 `app_id` 的行字段。                                                          |
| run_id_field     | String | 否       | -                      | 映射到 Mem0 `run_id` 的行字段。                                                          |
| metadata_field   | String | 否       | -                      | 映射到 Mem0 `metadata` 的行字段，必须解析为 JSON 对象。                                  |
| retry                        | Integer | 否       | -                     | 失败请求的最大重试次数。对于 `IOException` 失败，共享的 HTTP 重试器会将首次请求计入该次数；对于可重试的 HTTP 响应（`408`、`429`、`5xx`），该值表示额外的最大重试次数。 |
| retry_backoff_multiplier_ms | Integer | 否       | `100`                  | 请求失败时的重试退避间隔（毫秒），作为退避倍率使用。                                        |
| retry_backoff_max_ms        | Integer | 否       | `10000`                | 请求失败时的重试退避上限（毫秒）。                                                          |
| common-options   |        | 否       | -                      | Sink 插件通用参数，请参考 [Sink 通用选项](../common-options/sink-common-options.md)。     |

`user_id_field`、`agent_id_field`、`app_id_field`、`run_id_field` 这四个范围字段中，至少有一个必须在每一行上配置且非空。三个 `retry*` 选项继承自通用 HTTP sink 选项，作用于请求失败。

## 配置

```hocon
sink {
  Mem0 {
    api_key = "${MEM0_API_KEY}"
    messages_field = "messages"
    user_id_field = "user_id"
    api_base_url = "https://api.mem0.ai"
  }
}
```

`messages_field` 必须解析为数组。每行至少要有
`user_id_field`、`agent_id_field`、`app_id_field`、`run_id_field` 中的一个非空范围字段。
可选的 `metadata_field` 必须解析为 JSON 对象。

连接器使用 `POST /v3/memories/add/`，并发送 `Authorization: Token`、
`Content-Type: application/json` 和 `Accept: application/json`。删除、自托管 OSS
接口、事件轮询以及通用 Mem0 兼容协议不属于第一阶段范围。


## 开箱即用作业示例

下面的作业完整可跑：用 FakeSource 生成 5 行数据，并把每行的 `messages` 数组发送到 Mem0 Platform V3 的 add API。API 密钥在运行时通过 `-i` 传入。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-mem0
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/fake-to-mem0.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        user_id = string
        messages = "array<string>"
      }
    }
  }
}

sink {
  Mem0 {
    api_key = "${MEM0_API_KEY}"
    messages_field = "messages"
    user_id_field = "user_id"
    api_base_url = "https://api.mem0.ai"
  }
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/fake-to-mem0.conf -m local -i MEM0_API_KEY=m0-xxx
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，其上方会逐行打印相关数据。

<ChangeLog />
