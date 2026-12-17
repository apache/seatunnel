import ChangeLog from '../changelog/connector-file-bos.md';

# BosFile

> BOS 文件 Source 连接器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [多模态](../../introduction/concepts/connector-v2-features.md#多模态multimodal)

  使用 binary 格式读写任意类型文件（视频、图片等），可将任意文件同步到目标位置。

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

  一次 pollNext 读取 split 内全部数据，已读 split 会保存在 checkpoint 快照中。

- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义 split](../../introduction/concepts/connector-v2-features.md)
- [x] 文件格式
  - [x] text
  - [x] csv
  - [x] parquet
  - [x] orc
  - [x] json
  - [x] excel
  - [x] xml
  - [x] binary
  - [x] markdown
  - [x] pdf

## 描述

通过 BOS HDFS SDK 从百度智能云 BOS 读取文件数据。

:::tip

使用 Spark/Flink 时，需确保集群已集成 Hadoop 2.x。

使用 SeaTunnel Engine 时，Hadoop 相关 jar 已包含在 `${SEATUNNEL_HOME}/lib` 中。

使用本连接器需将 `bos-hdfs-sdk`（>= 1.0.4-community）放入 `${SEATUNNEL_HOME}/lib`。下载：[bos-hdfs-sdk-1.0.4-community.jar.zip](https://sdk.bce.baidu.com/console-sdk/bos-hdfs-sdk-1.0.4-community.jar.zip)。详见 `connector-file-bos/lib/README.md`。

:::

## 配置项

| 名称                       | 类型    | 必填 | 默认值                      |
|----------------------------|---------|------|-----------------------------|
| path                       | string  | 是   | -                           |
| file_format_type           | string  | 是   | -                           |
| bucket                     | string  | 是   | -                           |
| access_key                 | string  | 是   | -                           |
| secret_key                 | string  | 是   | -                           |
| endpoint                   | string  | 是   | -                           |
| read_columns               | list    | 否   | -                           |
| read_partitions | list | 否 | - |
| delimiter/field_delimiter  | string  | 否   | \001                        |
| row_delimiter              | string  | 否   | \n                          |
| parse_partition_from_path  | boolean | 否   | true                        |
| skip_header_row_number     | long    | 否   | 0                           |
| date_format                | string  | 否   | yyyy-MM-dd                  |
| datetime_format            | string  | 否   | yyyy-MM-dd HH:mm:ss         |
| time_format                | string  | 否   | HH:mm:ss                    |
| schema                     | config  | 否   | -                           |
| sheet_name                 | string  | 否   | -                           |
| parse_error_handle_way     | string  | 否   | FAIL                        |
| null_format                | string  | 否       | -                           |
| excel_use_header_line      | boolean | 否       | false                       |
| excel_engine               | string  | 否   | POI                         |
| poi_excel_max_file_size    | long    | 否   | 52428800                    |
| xml_row_tag                | string  | 否   | -                           |
| xml_use_attr_format        | boolean | 否   | -                           |
| csv_use_header_line        | boolean | 否   | false                       |
| file_filter_pattern        | string  | 否   | -                           |
| filename_extension         | string  | 否   | -                           |
| compress_codec             | string  | 否   | none                        |
| archive_compress_codec     | string  | 否   | none                        |
| encoding                   | string  | 否   | UTF-8                       |
| binary_chunk_size          | int     | 否   | 1024                        |
| binary_complete_file_mode  | boolean | 否   | false                       |
| file_filter_modified_start | string  | 否   | -                           |
| file_filter_modified_end   | string  | 否   | -                           |
| quote_char                 | string  | 否   | "                           |
| escape_char                | string  | 否   | -                           |
| recursive_file_scan        | boolean | 否   | true                        |
| sort_files_by_modification_time | boolean | 否   | false                       |
| common-options             |         | 否   | -                           |
| enable_file_split          | boolean | 否   | false                       |
| file_split_size            | long    | 否   | 134217728                   |
| markdown_rag_metadata_enabled | boolean | 否  | false                       |
| pdf_rag_metadata_enabled   | boolean | 否   | false                       |
| discovery_mode             | string  | 否   | once                        |
| scan_interval              | string  | 否   | 10S                         |
| start_mode                 | string  | 否   | earliest                    |
| sync_mode                  | string  | 否   | full                        |
| target_path                | string  | 否   | -                           |
| target_hadoop_conf         | map     | 否   | -                           |
| update_strategy            | string  | 否   | distcp                      |
| compare_mode               | string  | 否   | len_mtime                   |
| update_compare_parallelism | int     | 否   | 8                           |
| update_compare_bulk_threshold | int  | 否   | 0                           |
| post_sync_action           | string  | 否   | none                        |
| backup_path                | string  | 否   | -                           |
| retention_max_age          | string  | 否   | -                           |
| retention_check_interval   | string  | 否   | 1H                          |

### path [string]

桶下的源文件路径。

### bucket [string]

BOS 桶地址，例如 `bos://my-bucket`。

### access_key [string]

百度云 BOS 的 access key。

### secret_key [string]

百度云 BOS 的 secret key。

### endpoint [string]

BOS 的 endpoint，例如 `http://bj.bcebos.com`。

### file_format_type [string]

支持的文件类型：`text`、`csv`、`parquet`、`orc`、`json`、`excel`、`xml`、`binary`、`markdown`、`pdf`。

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

### common-options

Source 插件通用参数，详情请参见 [Source Common Options](../common-options/source-common-options.md)。

## 持续发现

`discovery_mode=continuous` 会让流式作业保持运行，并定期轮询 BOS 中的新增或变更对象。该模式使用现有文件对比逻辑，不消费 BOS 事件通知，也不会为对象删除或覆盖生成 changelog 行。

持续发现目前需要同时配置 `file_format_type="binary"` 和 `sync_mode="update"`。`target_path` 应与 sink 的基础 `path` 一致，以便源端跳过未变化对象。默认的 `discovery_mode="once"` 会保持原有有界读取行为。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  BosFile {
    bucket = "bos://source-bucket"
    path = "/watch/source"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    file_format_type = "binary"

    discovery_mode = "continuous"
    scan_interval = "10S"
    start_mode = "earliest"
    sync_mode = "update"
    target_path = "/watch/target"
  }
}

sink {
  BosFile {
    bucket = "bos://source-bucket"
    path = "/watch/target"
    tmp_path = "/watch/tmp"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    file_format_type = "binary"
  }
}
```

## 示例

```hocon
source {
  BosFile {
    bucket = "bos://source-bucket"
    path = "/warehouse/table/"
    file_format_type = "orc"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
  }
}
```

### 二进制文件同步

```hocon
source {
  BosFile {
    bucket = "bos://source-bucket"
    path = "/read/binary/"
    file_format_type = "binary"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    binary_chunk_size = 2048
  }
}

sink {
  BosFile {
    bucket = "bos://sink-bucket"
    path = "/write/binary/"
    file_format_type = "binary"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
  }
}
```

### 文件过滤

```hocon
source {
  BosFile {
    bucket = "bos://source-bucket"
    path = "/read/data/"
    file_format_type = "text"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    file_filter_pattern = "abc[DX]*.*"
    schema {
      fields {
        id = int
        name = string
      }
    }
  }
}
```

## 变更日志

<ChangeLog />
