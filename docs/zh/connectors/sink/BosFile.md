import ChangeLog from '../changelog/connector-file-bos.md';

# BosFile

> BOS 文件 Sink 连接器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过 BOS HDFS SDK 将数据写入百度智能云 BOS。

:::tip

使用 Spark/Flink 时，需确保集群已集成 Hadoop 2.x。

使用 SeaTunnel Engine 时，Hadoop 相关 jar 已包含在 `${SEATUNNEL_HOME}/lib` 中。

使用本连接器需将 `bos-hdfs-sdk`（>= 1.0.4-community）放入 `${SEATUNNEL_HOME}/lib`。下载：[bos-hdfs-sdk-1.0.4-community.jar.zip](https://sdk.bce.baidu.com/console-sdk/bos-hdfs-sdk-1.0.4-community.jar.zip)。

:::

## 主要特性

- [x] [多模态](../../introduction/concepts/connector-v2-features.md#多模态multimodal)

  使用 binary 格式读写任意类型文件，可将任意文件同步到目标位置。

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

  默认通过 2PC 提交保证 exactly-once

- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [ ] [定时 flush](../../introduction/concepts/connector-v2-features.md)

- [x] 文件格式
  - [x] text
  - [x] csv
  - [x] parquet
  - [x] orc
  - [x] json
  - [x] excel
  - [x] xml
  - [x] binary
  - [x] canal_json
  - [x] debezium_json
  - [x] maxwell_json

## 配置项

| 名称                                  | 类型    | 必填 | 默认值                                     | 描述 |
|---------------------------------------|---------|------|--------------------------------------------|------|
| path                                  | string  | 是   | -                                          | bucket 内写入目录 |
| tmp_path                              | string  | 否   | /tmp/seatunnel                             | 先写入临时目录，再通过 mv 提交到目标目录 |
| bucket                                | string  | 是   | -                                          | BOS bucket，例如 `bos://my-bucket` |
| access_key                            | string  | 是   | -                                          | BOS Access Key |
| secret_key                            | string  | 是   | -                                          | BOS Secret Key |
| endpoint                              | string  | 是   | -                                          | BOS Endpoint，例如 `http://bj.bcebos.com` |
| custom_filename                       | boolean | 否   | false                                      | 是否自定义文件名 |
| file_name_expression                  | string  | 否   | "${transactionId}"                         | custom_filename 为 true 时使用 |
| filename_time_format                  | string  | 否   | "yyyy.MM.dd"                               | custom_filename 为 true 时使用 |
| file_format_type                      | string  | 否   | "csv"                                      | 支持 text、csv、parquet、orc、json、excel、xml、binary 等 |
| filename_extension                    | string  | 否   | -                                          | 自定义文件扩展名 |
| field_delimiter                       | string  | 否   | text 为 '\001'，csv 为 ','                  | text/csv 格式使用 |
| row_delimiter                         | string  | 否   | "\n"                                       | text/csv/json 格式使用 |
| have_partition                        | boolean | 否   | false                                      | 是否按分区写入 |
| partition_by                          | array   | 否   | -                                          | have_partition 为 true 时使用 |
| partition_dir_expression              | string  | 否   | "${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/" | have_partition 为 true 时使用 |
| is_partition_field_write_in_file      | boolean | 否   | false                                      | have_partition 为 true 时使用 |
| sink_columns                          | array   | 否   |                                            | 为空时写入全部字段 |
| is_enable_transaction                 | boolean | 否   | true                                       | 开启后保证写入不丢不重，文件名自动加 `${transactionId}_` 前缀 |
| batch_size                            | int     | 否   | 1000000                                    | 单文件最大行数 |
| compress_codec                        | string  | 否   | none                                       | 压缩格式 |
| xml_root_tag                          | string  | 否   | RECORDS                                    | xml 格式使用 |
| xml_row_tag                           | string  | 否   | RECORD                                     | xml 格式使用 |
| xml_use_attr_format                   | boolean | 条件必填   | -                                          | `file_format_type` 为 `xml` 时必填。 |
| single_file_mode                      | boolean | 否   | false                                      | 每个并行度只输出一个文件 |
| create_empty_file_when_no_data        | boolean | 否   | false                                      | 上游无数据时仍生成空文件 |
| parquet_avro_write_timestamp_as_int96 | boolean | 否   | false                                      | parquet 格式使用 |
| parquet_avro_write_fixed_as_int96     | array   | 否   | -                                          | parquet 格式使用 |
| encoding                              | string  | 否   | "UTF-8"                                    | json/text/csv/xml 格式使用 |
| max_rows_in_memory                    | int     | 否   | -                                          | 仅在 file_format_type 为 excel 时使用。 |
| sheet_max_rows                        | int     | 否   | 1048576                                    | 仅在 file_format_type 为 excel 时使用。 |
| sheet_name                            | string  | 否   | Sheet0                                     | 仅在 file_format_type 为 excel 时使用。 |
| csv_string_quote_mode                 | enum    | 否   | MINIMAL                                    | 仅在文件格式为 CSV 时使用。 |
| enable_header_write                   | boolean | 否   | false                                      | 仅在 file_format_type 为 text,csv 时使用。<br/> false:不写入表头,true:写入表头。 |
| date_format                           | string  | 否   | yyyy-MM-dd                                 | 仅在 file_format_type 为 `text`、`csv`、`excel` 或 `xml` 时使用。日期类型格式，用于告知 connector 如何写出 date 值。支持格式（示例）：`yyyy-MM-dd`、`yyyy.MM.dd`、`yyyy/MM/dd`。 |
| datetime_format                       | string  | 否   | yyyy-MM-dd HH:mm:ss                        | 仅在 file_format_type 为 `text`、`csv`、`excel` 或 `xml` 时使用。时间戳类型格式，用于告知 connector 如何写出 datetime 值。支持格式：`yyyy-MM-dd HH:mm:ss`、`yyyy.MM.dd HH:mm:ss`、`yyyy/MM/dd HH:mm:ss`、`yyyyMMddHHmmss`。 |
| time_format                           | string  | 否   | HH:mm:ss                                   | 仅在 file_format_type 为 `text`、`csv`、`excel` 或 `xml` 时使用。时间类型格式，用于告知 connector 如何写出 time 值。支持格式（示例）：`HH:mm:ss`、`HH:mm:ss.SSS`。 |
| merge_update_event                    | boolean | 否   | false                                      | 仅当 file_format_type 为 canal_json、debezium_json 或 maxwell_json 时使用。设为 true 时，UPDATE_AFTER 和 UPDATE_BEFORE 事件会合并为 UPDATE 事件数据 |
| schema_evolution_enabled              | boolean | 否   | false                                      | 开启 Schema 演变支持，适用于 CDC 管道。为 true 时，来自上游的 ADD/DROP/RENAME/MODIFY 列事件无需重启作业即可应用到 Sink。不支持 binary 格式。 |
| schema_save_mode                      | string  | 否   | CREATE_SCHEMA_WHEN_NOT_EXIST               | 现有目录处理方式 |
| data_save_mode                        | string  | 否   | APPEND_DATA                                | 现有数据处理方式 |
| common-options                        | object  | 否   | -                                          | Sink 插件通用参数，请参考 [Sink Common Options](../common-options/sink-common-options.md) |

## 示例

分区写入 text 文件：

```hocon
sink {
  BosFile {
    path = "/sink"
    bucket = "bos://sink-bucket"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    file_format_type = "text"
    have_partition = true
    partition_by = ["age"]
    partition_dir_expression = "${k0}=${v0}"
    is_enable_transaction = true
  }
}
```

简单 text 写入：

```hocon
sink {
  BosFile {
    bucket = "bos://sink-bucket"
    path = "/warehouse/table/"
    file_format_type = "text"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    row_delimiter = "\n"
    field_delimiter = ","
    is_enable_transaction = true
  }
}
```

## 开箱即用作业示例

下面的作业完整可跑：用 FakeSource 生成 5 行数据，并把它们以文本文件写入百度云 BOS。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-file-bos
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/fake-to-bosfile.conf`：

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
        name = string
        age = int
      }
    }
  }
}

sink {
  BosFile {
    bucket = "bos://your-bucket"
    path = "/seatunnel/output"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    endpoint = "http://bj.bcebos.com"
    file_format_type = "text"
    field_delimiter = ","
    row_delimiter = "\n"
  }
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/fake-to-bosfile.conf -m local
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，配置路径下会生成输出文件，每行数据一条记录。

## 变更日志

<ChangeLog />
