import ChangeLog from '../changelog/connector-maxcompute.md';

# Maxcompute

> Maxcompute 源连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

用于从 Maxcompute 读取数据。连接器支持 AccessKey（`accessId`/`accesskey`）认证、STS Token 临时认证，以及阿里云默认凭据链（环境变量、ECS RAM 角色等）免密认证；支持通过 `table_name` 读取单表、通过 `table_list` 读取多表，并支持分区表、自定义列和并行读取所需的 `split_row`。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 选项

| 名称            | 类型   | 必需                               | 默认值 | 说明                                                                                                        |
|-----------------|--------|------------------------------------|--------|-------------------------------------------------------------------------------------------------------------|
| accessId        | string | 否                                 | -      | 访问 MaxCompute 的 AccessKey ID。                                                                            |
| accesskey       | string | 否                                 | -      | 访问 MaxCompute 的 AccessKey Secret。                                                                       |
| sts_token       | string | 否                                 | -      | MaxCompute 临时认证 STS Token。配置 `sts_token` 时，`accessId` 与 `accesskey` 必填。                          |
| endpoint        | string | 是                                 | -      | MaxCompute 端点，以 `http` 开头。                                                                            |
| project         | string | 否                                 | -      | 在阿里云中创建的 MaxCompute 项目。选项规则不强制要求：`table_list` 的每一项都可以单独配置 `project` 覆盖外层值，因此外层配置是可选的。除非每个 `table_list` 条目都自带 `project`，否则请配置该参数。 |
| table_name      | string | 未配置 `table_list` 时必填          | -      | 目标 MaxCompute 表名，例如 `fake`。                                                                          |
| schema_name     | string | 否                                 | -      | MaxCompute Schema 名称（Project 与 Table 之间的命名空间）。仅当表位于非默认 Schema 时需要设置。               |
| partition_spec  | string | 否                                 | -      | MaxCompute 分区表的规范，例如 `ds='20220101'`。                                                              |
| split_row       | int    | 否                                 | 10000  | 每个 split 包含的行数。                                                                                       |
| read_columns    | Array  | 否                                 | -      | 要读取的列，例如 `["col1", "col2"]`。仅在未声明内联 `schema` 时生效：通过 catalog 发现读取的表未设置 `read_columns` 时读取全部列，自带内联 `schema` 的表输出 schema 中的字段。                                                    |
| table_list      | Array  | 未配置 `table_name` 时必填             | -      | 要读取的表列表；可替代 `table_name` 一次读取多张 MaxCompute 表。                                              |
| tunnel_endpoint | string | 否                                 | -      | MaxCompute Tunnel 服务的自定义端点；未配置时根据区域自动推断。                                                |
| tunnel_name     | string | 否                                 | -      | Tunnel Quota 名称；需同时将 `endpoint` 与 `tunnel_endpoint` 配置为 VPC 端点。                                |
| connect_timeout_ms        | long | 否 | 10000  | ODPS REST 客户端（元数据/catalog 调用）的 HTTP 连接超时，单位毫秒。默认 10000（10 秒）。            |
| read_timeout_ms           | long | 否 | 120000 | ODPS REST 客户端（元数据/catalog 调用）的 HTTP 读超时，单位毫秒。默认 120000（120 秒）。           |
| retry_times               | int  | 否 | 4      | ODPS REST 客户端最大重试次数。默认 4。                                                              |
| tunnel_connect_timeout_ms | long | 否 | 180000 | Tunnel 客户端（批量数据下载）的 HTTP 连接超时，单位毫秒。默认 180000（180 秒）。                   |
| tunnel_read_timeout_ms    | long | 否 | 300000 | Tunnel 客户端（批量数据下载）的 HTTP 读超时，单位毫秒。默认 300000（300 秒）。                     |
| tunnel_retry_times        | int  | 否 | 4      | Tunnel 客户端最大重试次数。默认 4。                                                                |
| schema          | config | 否                                 | -      | 源表结构。声明了内联 `schema` 时，schema 中的字段即输出字段列表；`read_columns` 不会应用到它。                                                       |
| common-options  |        | 否                                 | -      | Source 插件通用参数，例如 `plugin_output`。                                                                  |

### accessId [string]

`accessId` 您的 Maxcompute 密钥 Id.

### accesskey [string]

`accesskey` 您的 Maxcompute 密钥.

### sts_token [string]

`sts_token` 您的 MaxCompute STS Token，用于临时认证。 **注意：** 如果提供了 `sts_token`，则必须同时提供 `accessId` 和 `accesskey`。

> **免密认证 (ECS RAM Role, OIDC / RRSA, 环境变量等)**
> 要使用免密认证，只需将 `accessId`、`accesskey` 和 `sts_token` 全部留空不填。连接器将自动回退到阿里云默认凭据链 (DefaultCredentialsProvider) 读取凭证（包括环境变量、系统属性、CLI 配置文件、OIDC 以及 ECS RAM 角色）。
>
> **VPC STS 端点配置 (ACK RRSA / OIDC 环境)**:
> 在使用 RRSA (RAM Roles for Service Accounts) 或 OIDC 认证的阿里云容器服务 ACK (Kubernetes) 环境中：
> - 可设置环境变量 `ALIBABA_CLOUD_VPC_ENDPOINT_ENABLED=true` 以及 `ALIBABA_CLOUD_STS_REGION=<region-id>`（例如 `cn-hangzhou`），使 STS AssumeRole 请求通过专有网络 VPC 端点（`sts-vpc.<region>.aliyuncs.com`）解析与访问。
> - 这两项环境变量必须同时配置。若仅设置了 `ALIBABA_CLOUD_VPC_ENDPOINT_ENABLED=true` 而未指定 `ALIBABA_CLOUD_STS_REGION`，SDK 将回退至公网 STS 端点（`sts.aliyuncs.com`）。
>
> **运行时凭证刷新机制**:
> 对于长时间运行的流式作业或耗时超出 Token 有效期的批处理任务，`AklessAccount` 会在缓存凭证过期或达到失效阈值时按需同步刷新凭证，无需手动轮换凭据或重启作业。

### endpoint [string]

您的 MaxCompute 端点，以 `http` 开头。此选项必填，不能是空字符串或仅包含空白字符。空白值会在配置校验阶段被拒绝，不会进入 MaxCompute 连接阶段。

### project [string]

`project` 您在阿里云中创建的 Maxcompute 项目。

### table_name [string]

`table_name` 目标 Maxcompute 表名，例如：`fake`。

`table_name` 和 `table_list` 不能同时配置。读取单表时使用 `table_name`，读取多表时使用 `table_list`。

### partition_spec [string]

`partition_spec` Maxcompute 分区表的规范，例如: ds='20220101'。

### schema_name [string]

`schema_name` MaxCompute Schema 名称（Project 与 Table 之间的命名空间）。
仅当表位于 MaxCompute 项目的**非默认 Schema** 时才需要设置。
参见 [Schema 相关操作](https://help.aliyun.com/zh/maxcompute/user-guide/schema-related-operations)。

使用 `table_list` 时，每个条目可以单独指定 `schema_name`，会覆盖顶层的值。

默认值：不设置（使用项目默认 Schema）。

### split_row [int]

`split_row` 每次拆分的行数，默认值: 10000.

### read_columns [Array]

`read_columns` 要读取的列，例如. ["col1", "col2"]。对于通过 catalog 发现读取的表（未声明内联 `schema`），未设置 `read_columns` 时读取该表的全部列；对于配置项自带内联 `schema` 的表，schema 中的字段就是输出字段列表，`read_columns` 不会应用到它。

### table_list [Array]

要读取的表列表，您可以使用此配置代替 `table_name`。

每个表配置项都必须包含 `table_name`，也可以单独覆盖 `project`、`schema_name`、`partition_spec`、`split_row` 和 `read_columns`。如果表配置项没有设置 `project`、`schema_name`、`partition_spec` 或 `split_row`，连接器会使用顶层配置。`split_row` 的顶层回退有一个例外：自带内联 `schema` 的表配置项只使用自身的 `split_row`，不会继承顶层的 `split_row`；此时若配置项未设置 `split_row`，则使用选项默认值 10000。注意 `read_columns` 是回退规则的例外：顶层的 `read_columns` 不会应用到 `table_list` 的表上。每个表配置项可以单独设置 `read_columns`，它只对没有内联 `schema` 的配置项生效：依赖 catalog 发现的配置项未设置 `read_columns` 时读取该表的全部列，而自带内联 `schema` 的配置项输出 schema 中的字段。

当一个任务需要用同一组账号、endpoint 和默认 project 读取多张 MaxCompute 表时，可以使用该模式。

### tunnel_endpoint [String]

MaxCompute Tunnel 服务的自定义端点。未配置时，连接器会根据区域自动推断默认 Tunnel 端点。
一般只有自定义网络、调试或本地开发时才需要配置，例如 `http://maxcompute:8080`。

通常，您**不需要**设置 `tunnel_endpoint`。仅在自定义网络、调试或本地开发时才需要。

示例值：

- `https://dt.cn-hangzhou.maxcompute.aliyun.com`
- `https://dt.ap-southeast-1.maxcompute.aliyun.com`
- `http://maxcompute:8080`

默认值：未设置（从区域自动推断）

### tunnel_name [String]

`tunnel_name` 指定 Tunnel Quota 名称，用于独占资源组。

Tunnel Quota 允许您使用专用的计算资源进行 MaxCompute Tunnel 数据传输，从而提供更好的性能和资源隔离。

**重要提示**：Tunnel Quota 仅在 **VPC（虚拟私有云）端点**下生效，暂不支持公共网络访问。使用 `tunnel_name` 时，必须同时配置 `endpoint` 和 `tunnel_endpoint` 为 VPC 端点。

如果未指定，将使用默认的 Tunnel quota。

示例值：

- `your_tunnel_quota_name`

默认值：未设置（使用默认 quota）

> **客户端超时与重试**
> MaxCompute 有两个 HTTP 客户端。**ODPS REST 客户端**负责控制面（表/schema 查询、catalog 列表），
> 用 `connect_timeout_ms`、`read_timeout_ms`、`retry_times` 调整；**Tunnel 客户端**负责数据面（批量行下载），
> 用 `tunnel_*` 系列调整。单独设置 REST 参数**不会**改变 Tunnel 客户端的超时。
> 毫秒值会被转换为整秒，最小值为 `1000`。

### connect_timeout_ms [long]

`connect_timeout_ms` MaxCompute ODPS REST 客户端的 HTTP 连接超时，该客户端处理元数据与 catalog 调用（表/schema 查询、表列表）。单位毫秒。默认 `10000`（10 秒）。

### read_timeout_ms [long]

`read_timeout_ms` ODPS REST 客户端（元数据/catalog 调用）的 HTTP 读超时，单位毫秒。默认 `120000`（120 秒）。当项目下表非常多或 schema 极宽导致拉取超时时调大。

### retry_times [int]

`retry_times` ODPS REST 客户端在瞬态失败时的最大重试次数。默认 `4`。

### tunnel_connect_timeout_ms [long]

`tunnel_connect_timeout_ms` Tunnel 客户端（执行批量数据下载）的 HTTP 连接超时，单位毫秒。默认 `180000`（180 秒）。

### tunnel_read_timeout_ms [long]

`tunnel_read_timeout_ms` Tunnel 客户端（批量数据下载）的 HTTP 读超时，单位毫秒。默认 `300000`（300 秒）。当单次读请求超过 5 分钟（大表或大分区）时调大。

### tunnel_retry_times [int]

`tunnel_retry_times` Tunnel 客户端在瞬态失败时的最大重试次数。默认 `4`。

### common options

源插件常用参数, 详见 [源通用选项](../common-options/source-common-options.md) .

## 示例

### 表读取

```hocon
source {
  Maxcompute {
    accessId="<your access id>"
    accesskey="<your access Key>"
    endpoint="<http://service.odps.aliyun.com/api>"
    project="<your project>"
    table_name="<your table name>"
    #tunnel_endpoint="<your tunnel endpoint>"
    #partition_spec="<your partition spec>"
    #split_row = 10000
    #read_columns = ["col1", "col2"]
  }
}
```

### 使用表列表读取

```hocon
source {
  Maxcompute {
    accessId="<your access id>"
    accesskey="<your access Key>"
    endpoint="<http://service.odps.aliyun.com/api>"
    project="<your project>" # default project
    #tunnel_endpoint="<your tunnel endpoint>"
    table_list = [
      {
        table_name = "test_table"
        #partition_spec="<your partition spec>"
        #split_row = 10000
        #read_columns = ["col1", "col2"]
      },
      {
        project = "test_project"
        table_name = "test_table2"
        #partition_spec="<your partition spec>"
        #split_row = 10000
        #read_columns = ["col1", "col2"]
      }
    ]
  }
}
```

## 开箱即用作业示例

下面的作业完整可跑：读取一张 ODPS 表，并把每一行数据打印到 SeaTunnel 日志。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-maxcompute
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/maxcompute-to-console.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Maxcompute {
    accessId = "<your access id>"
    accesskey = "<your access key>"
    endpoint = "http://service.odps.aliyun.com/api"
    project = "<your project>"
    table_name = "<your table name>"
  }
}

sink {
  Console {}
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/maxcompute-to-console.conf -m local
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，其上方会逐行打印相关数据。

## 变更日志

<ChangeLog />
