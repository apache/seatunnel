import ChangeLog from '../changelog/connector-file-gcs.md';

# GcsFile

> Google Cloud Storage 文件 Source 连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [多模态](../../introduction/concepts/connector-v2-features.md#多模态multimodal)
- [x] 多表 Source
- [x] 文件格式：`text`、`csv`、`parquet`、`orc`、`json`、`excel`、`xml`、`binary`、`markdown` 和 `pdf`

## 描述

通过 Google Cloud Storage Hadoop 连接器读取 GCS 文件。格式解析、Schema 发现、列投影、文件切分和多表任务复用 SeaTunnel File Source 的现有实现。

`bucket` 必须是 `gs://my-bucket` 形式的存储桶 URI。`path` 是存储桶内的对象或前缀，例如 `/data/orders`。不要把对象路径写入 `bucket`。

## 依赖

本连接器使用 `com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.33:shaded`。该依赖采用 Apache License 2.0，并以 Java 8 为目标版本。shaded GCS Hadoop 库已打包到 `connector-file-gcs` 连接器 JAR 中。Spark 和 Flink 部署必须在驱动节点和所有工作节点提供兼容的 Hadoop 3 运行环境。

## 认证

连接器支持以下认证方式：

1. **应用默认凭据（ADC）**：不配置 `service_account_key_file`。Hadoop GCS 连接器会从 `GOOGLE_APPLICATION_CREDENTIALS` 或 Google Cloud 运行环境绑定的服务账号获取凭据。
2. **服务账号 JSON 文件**：配置 `service_account_key_file`。该本地路径必须以相同位置存在于每个读取 GCS 的节点上。

显式配置的 `service_account_key_file` 优先于 `hadoop_gcs_properties` 中的同名 Hadoop 属性。

## 配置项

| 名称 | 类型 | 是否必填 | 默认值 | 描述 |
|------|------|----------|--------|------|
| path | string | 是 | - | `bucket` 内的对象或前缀路径，例如 `/data/orders`。 |
| file_format_type | string | 是 | - | 文件格式：`text`、`csv`、`parquet`、`orc`、`json`、`excel`、`xml`、`binary`、`markdown` 或 `pdf`。 |
| bucket | string | 是 | - | GCS 存储桶 URI，例如 `gs://my-bucket`。 |
| service_account_key_file | string | 否 | - | 每个工作节点上的服务账号 JSON 文件。省略时使用 ADC。 |
| hadoop_gcs_properties | map | 否 | - | 额外的 `fs.gs.*` Hadoop 属性。显式连接器配置优先。 |
| schema | config | 条件必填 | - | `text`、`json`、`excel`、`csv` 和 `xml` 格式需要配置。参见 [Schema 功能](../../introduction/concepts/schema-feature.md)。 |
| read_columns | list | 否 | - | 从数据源投影的列。 |
| read_partitions | list | 否 | - | 用户希望读取的分区列表，例如 `["year=2024"]`。设置后仅读取这些分区。 |
| field_delimiter | string | 否 | text 为 `\001`，csv 为 `,` | text 和 CSV 的字段分隔符。未设置时，text 默认为 `\001`，CSV 默认为 `,`。`delimiter` 是其别名。 |
| row_delimiter | string | 否 | `\n` | text 文件的行分隔符。 |
| skip_header_row_number | long | 否 | `0` | 跳过 text 或 CSV 文件开头的行数。 |
| csv_use_header_line | boolean | 否 | `false` | 是否使用标题行来解析文件，仅在 file_format 为 `csv` 且文件包含符合 RFC 4180 的标题行时使用。 |
| encoding | string | 否 | `UTF-8` | text、JSON、CSV 和 XML 的字符编码。 |
| date_format | string | 否 | `yyyy-MM-dd` | 日期类型格式，用于告诉连接器如何将字符串转换为日期。 |
| datetime_format | string | 否 | `yyyy-MM-dd HH:mm:ss` | 时间戳类型格式，用于告诉连接器如何将字符串转换为时间戳。 |
| time_format | string | 否 | `HH:mm:ss` | 时间类型格式，用于告诉连接器如何将字符串转换为时间。 |
| parse_partition_from_path | boolean | 否 | `true` | 从 `/year=2026/month=08` 形式的路径解析分区值。 |
| recursive_file_scan | boolean | 否 | `true` | 是否递归扫描子目录。 |
| file_filter_pattern | string | 否 | - | 文件名过滤模式。 |
| file_filter_modified_start | string | 否 | - | 按最后修改时间过滤文件。过滤修改时间晚于等于该时间的文件（含该时间），默认格式为 `yyyy-MM-dd HH:mm:ss`。 |
| file_filter_modified_end | string | 否 | - | 按最后修改时间过滤文件。过滤修改时间早于该时间的文件（不含该时间），默认格式为 `yyyy-MM-dd HH:mm:ss`。 |
| sort_files_by_modification_time | boolean | 否 | `false` | 是否按修改时间降序排序文件。读取不断演化的 schema 时启用此选项，可确保 schema 推断使用最新的文件。 |
| filename_extension | string | 否 | - | 文件扩展名过滤，例如 `csv` 或 `.json`。 |
| compress_codec | string | 否 | `none` | 单个压缩文件的压缩编码。 |
| archive_compress_codec | string | 否 | `none` | 归档压缩编码。 |
| enable_file_split | boolean | 否 | `false` | 为未压缩的 text、CSV、JSON 和 Parquet 文件启用逻辑切分。 |
| file_split_size | long | 条件必填 | `134217728` | `enable_file_split=true` 时的切分大小，单位为字节。 |
| parse_error_handle_way | string | 否 | `FAIL`      | 某一行转换失败时的处理方式。`FAIL` 使任务失败，`SKIP` 跳过该行。仅支持 `text`、`json` 和 `csv`。 |
| null_format | string | 否 | - | 表示空值的文本。 |
| binary_chunk_size | int | 否 | 1024 | 仅在 file_format_type 为 binary 时使用。读取二进制文件的块大小（以字节为单位）。较大的值可能会提高大文件的性能，但会使用更多内存。 |
| binary_complete_file_mode | boolean | 否 | false | 仅在 file_format_type 为 binary 时使用。是否将完整文件作为单个块读取，而不是分割成块。 |
| markdown_rag_metadata_enabled | boolean | 否 | false | 读取 markdown 文件时是否追加面向 RAG 的元数据列。仅在 file_format_type 为 `markdown` 时有效。 |
| pdf_rag_metadata_enabled | boolean | 否 | false | 读取 PDF 文件时是否追加面向 RAG 的元数据列。仅在 file_format_type 为 `pdf` 时有效。 |
| quote_char | string | 否 | `"` | CSV 引号字符。 |
| escape_char | string | 否 | - | CSV 转义字符。 |
| sheet_name | string | 否 | - | 要读取的 Excel 工作表。 |
| excel_use_header_line | boolean | 否 | false | 使用 Excel 第一行作为表头按列名映射字段，仅在 file_format_type 为 excel 时使用。 |
| excel_engine | string | 否 | `POI` | Excel 读取器：`POI` 或 `EasyExcel`。 |
| poi_excel_max_file_size | long | 否 | `52428800` | POI 引擎可读取的最大 Excel 文件字节数。 |
| xml_row_tag | string | 条件必填 | - | 表示一行数据的 XML 元素。 |
| xml_use_attr_format | boolean | 条件必填 | - | 是否从 XML 属性读取值。 |
| discovery_mode | string | 否 | `once` | `once` 或 `continuous`。连续发现当前要求 update 同步和 binary 格式。 |
| scan_interval | string | 否 | `10S` | 连续发现的轮询间隔。 |
| start_mode | string | 否 | `earliest` | `earliest` 处理已有文件，`latest` 从后续变更开始。 |
| sync_mode | string | 否 | `full` | `full` 或 `update`。update 当前仅支持 binary 格式。 |
| target_path | string | 条件必填 | - | `sync_mode=update` 时必填，用于按相对路径比较对象。 |
| target_hadoop_conf | map | 否 | - | 比较目标文件系统的 Hadoop 配置。 |
| update_strategy | string | 否 | `distcp` | 更新比较策略：`distcp` 或 `strict`。 |
| compare_mode | string | 否 | `len_mtime` | `len_mtime` 或 `checksum`；checksum 要求 strict 策略。 |
| update_compare_parallelism | int | 否 | `8` | 目标元数据查询并行度，范围为 1 到 64。 |
| update_compare_bulk_threshold | int | 否 | `0` | 正数表示达到阈值后使用批量目录列举；`0` 表示禁用。 |
| post_sync_action | string | 否 | `none` | 连续发现对象完成 checkpoint 后的动作：`none`、`delete` 或 `backup`。 |
| backup_path | string | 条件必填 | - | `post_sync_action=backup` 时必填，且不能与源路径重叠。 |
| retention_max_age | string | 否 | - | SeaTunnel 备份对象的最大保留时间。 |
| retention_check_interval | string | 否 | `1H` | 备份保留扫描间隔。 |
| metalake_type | string | 否 | `gravitino` | Metalake 服务类型，目前支持 `gravitino`。 |
| common-options | | 否 | - | 参见 [Source 通用配置](../common-options/source-common-options.md)。 |

### parse_error_handle_way [string]

某一行转换为 `SeaTunnelRow` 失败时的处理方式。支持的值：`FAIL`（默认）和 `SKIP`。

- `FAIL`：遇到第一行无法转换的数据时任务失败。
- `SKIP`：跳过该行并读取下一行。任务不会失败，也不会触发重试。

仅当 `file_format_type` 为 `text`、`json` 或 `csv` 时支持 `SKIP`。对其他格式使用 `SKIP` 会在创建任务时被拒绝。

**行为说明**
- `SKIP` 只作用于把已经切分好的记录（文本行、JSON 行或 CSV 记录）转换为数据行的过程，例如某个值与列类型不匹配。
- 以下情况仍会使任务失败：I/O、字符集和解压错误，配置和 schema 错误，CSV 解析器错误（例如引号未闭合），以及数据行转换完成之后的失败（列投影、分区合并、写入下游）。
- 对每个 split，日志会为前 10 个被跳过的行各输出一条 `WARN`（包含文件名、split 起始偏移、行在 split 内的序号和异常类名，不包含行内容和异常信息），并输出一条包含跳过行数和输出行数的汇总日志。
- 对归档文件（`archive_compress_codec` 不为 `none`），由于每个归档条目是单独读取的，计数、10 行上限和汇总日志按每个归档条目分别统计，而不是按整个 split。

**限制说明**
- `SKIP` 可能没有任何输出。如果 schema、格式或分隔符与数据不匹配，所有行都可能转换失败，任务仍会成功结束且结果为空。当空结果会造成破坏时（例如下游写入会覆盖或清空目标），请不要使用 `SKIP`。
- `SKIP` 只跳过被检测为失败的行，不保证数据完整性。值内部的换行会把一条记录切成多行，这些行不一定无效；对于 `text`，缺少的末尾字段会被读作 `null`。这类文件请使用数据中不会出现的 `row_delimiter`。
- 结果不受 `enable_file_split` 设置的影响。

## 示例

### 使用 ADC 读取 Parquet

```hocon
source {
  GcsFile {
    bucket = "gs://my-bucket"
    path = "/warehouse/orders"
    file_format_type = "parquet"
  }
}
```

### 使用服务账号读取 CSV

```hocon
source {
  GcsFile {
    bucket = "gs://my-bucket"
    path = "/landing/customers"
    file_format_type = "csv"
    service_account_key_file = "/opt/seatunnel/keys/gcs-reader.json"
    skip_header_row_number = 1
    schema {
      fields {
        id = long
        name = string
      }
    }
    hadoop_gcs_properties = {
      "fs.gs.project.id" = "my-project"
    }
  }
}
```

## Changelog

<ChangeLog />
