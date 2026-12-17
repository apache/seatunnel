import ChangeLog from '../changelog/connector-file-s3.md';

# S3File

> S3文件数据源连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [多模态](../../introduction/concepts/connector-v2-features.md#多模态multimodal)

  使用二进制文件格式读取和写入任何格式的文件，例如视频、图片等。简而言之，任何文件都可以同步到目标位置。

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

  在一次pollNext调用中读取分片中的所有数据。将读取的分片保存在快照中。

- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户定义的分片](../../introduction/concepts/connector-v2-features.md)
- [x] 文件格式类型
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

从aws s3文件系统读取数据。

### 连接预检查

`--dry-run connect` 可以在提交作业前检查单表 S3A 数据源。需要配置
`bucket = "s3a://your-bucket"`、绝对 `path`、显式内联 `schema.fields` 或
`schema.columns`，并将 `file_format_type` 设置为 `text`、`csv`、`json` 或
`xml`。同时设置 `parse_partition_from_path = false`，且不配置 `read_columns`。
此元数据检查不推断文件结构、投影或分区字段。不支持的配置会使连接预检查失败并
返回说明，不改变正常作业的行为。

检查复用 Hadoop S3A 的端点、凭证链、代理和路径访问配置，使用 HEAD 获取对象元数据，
或执行一次 `maxKeys=1`、分隔符为 `/` 的前缀列表请求。它不会打开文件内容、递归列举
文件、创建读取器、上传或删除对象，也不会初始化共享文件系统。检查具体对象不需要
列举权限，检查前缀需要列举权限。对于 `discovery_mode = "continuous"`，成功的空列表
可以通过检查，因为文件可能稍后到达。批处理模式下，没有目录标记的空虚拟前缀会失败，
但可访问的空桶根路径可以通过。桶不存在或请求被拒绝时，两种模式均失败。

预检查将建立连接和套接字超时限制为最多 5 秒，并保留更小的正值，禁用 SDK 请求重试，
这些限制也适用于桶级覆盖配置。它们不是 DNS、凭证提供器初始化或 SDK 初始化的总耗时
限制，不改变正常作业的超时和重试设置。

首个版本不支持 `tables_configs`、旧 `s3n` 桶、SSE-C 客户提供的加密密钥、
`fs.s3a.security.credential.provider.path`、S3Guard、分段上传清理以及自定义 S3 客户端工厂。
通过检查不代表文件内容可读、格式或数据结构正确，也不验证工作节点凭证、目标端、更新
或同步后操作的权限。

将满足上述条件的作业配置保存为 `config/s3-to-console.conf`（这是用户自行创建的文件，
并非内置模板），然后在 SeaTunnel 安装目录中执行：

```bash
bin/seatunnel.sh --config config/s3-to-console.conf --dry-run connect -e local
```

## 支持的数据源信息

| 数据源 | 支持的版本 |
|------------|--------------------|
| S3         | current            |

## 依赖

> 如果您使用spark/flink，为了使用此连接器，您必须确保您的spark/flink集群已经集成了hadoop。测试过的hadoop版本是2.x。<br/>
>
> 如果您使用SeaTunnel Zeta，它在您下载和安装SeaTunnel Zeta时会自动集成hadoop jar。您可以检查${SEATUNNEL_HOME}/lib下的jar包来确认这一点。<br/>
> 要使用此连接器，您需要将hadoop-aws-3.1.4.jar和aws-java-sdk-bundle-1.12.692.jar放在${SEATUNNEL_HOME}/lib目录中。

## 数据类型映射

数据类型映射与正在读取的文件类型相关，我们支持以下文件类型：

`text` `csv` `parquet` `orc` `json` `excel` `xml`

### JSON文件类型

如果您将文件类型指定为`json`，您还应该指定schema选项来告诉连接器如何将数据解析为您想要的行。

例如：

上游数据如下：

```json

{"code":  200, "data":  "get success", "success":  true}

```

您也可以在一个文件中保存多条数据，并用换行符分隔：

```json lines

{"code":  200, "data":  "get success", "success":  true}
{"code":  300, "data":  "get failed", "success":  false}

```

您应该按如下方式指定schema：

```hocon

schema {
    fields {
        code = int
        data = string
        success = boolean
    }
}

```

连接器将生成如下数据：

| code |    data     | success |
|------|-------------|---------|
| 200  | get success | true    |

### 文本或CSV文件类型

如果将 `file_format_type` 设置为 `json`、`excel` 或 `xml`，则必须设置 `schema` 字段来告诉连接器如何将数据解析为行。对于 `text`，`schema` 字段是可选的：不配置时，连接器会把每行输入读取为一个 `content` 字符串列。对于 `csv`，`schema` 字段同样是可选的，但读取器仍会按 CSV 解析该行并把各个字段映射到输出列，因此整行原始内容不会写入 `content`：不配置 schema 时，每行只有第一个字段会进入 `content`（存在表头行时按列名与 `content` 匹配）。需要 CSV 的所有字段时请显式配置 `schema`。

如果您设置了`schema`字段，您还应该设置选项`field_delimiter`，除非`file_format_type`是`csv`、`xml`、`excel`

您可以按如下方式设置schema和分隔符：

```hocon

field_delimiter = "#"
schema {
    fields {
        name = string
        age = int
        gender = string 
    }
}

```

连接器将生成如下数据：

|     name      | age | gender |
|---------------|-----|--------|
| tyrantlucifer | 26  | male   |

### Orc文件类型

如果您将文件类型指定为`parquet` `orc`，则不需要schema选项，连接器可以自动找到上游数据的schema。

| Orc数据类型                          | SeaTunnel数据类型                 |
|----------------------------------|-------------------------------|
| BOOLEAN                          | BOOLEAN                       |
| INT                              | INT                           |
| BYTE                             | BYTE                          |
| SHORT                            | SHORT                         |
| LONG                             | LONG                          |
| FLOAT                            | FLOAT                         |
| DOUBLE                           | DOUBLE                        |
| BINARY                           | BINARY                        |
| STRING<br/>VARCHAR<br/>CHAR<br/> | STRING                        |
| DATE                             | LOCAL_DATE_TYPE               |
| TIMESTAMP                        | LOCAL_DATE_TIME_TYPE          |
| DECIMAL                          | DECIMAL                       |
| LIST(STRING)                     | STRING_ARRAY_TYPE             |
| LIST(BOOLEAN)                    | BOOLEAN_ARRAY_TYPE            |
| LIST(TINYINT)                    | BYTE_ARRAY_TYPE               |
| LIST(SMALLINT)                   | SHORT_ARRAY_TYPE              |
| LIST(INT)                        | INT_ARRAY_TYPE                |
| LIST(BIGINT)                     | LONG_ARRAY_TYPE               |
| LIST(FLOAT)                      | FLOAT_ARRAY_TYPE              |
| LIST(DOUBLE)                     | DOUBLE_ARRAY_TYPE             |
| Map<K,V>                         | MapType，K和V的类型将转换为SeaTunnel类型 |
| STRUCT                           | SeaTunnelRowType              |

### Parquet文件类型

如果您将文件类型指定为`parquet` `orc`，则不需要schema选项，连接器可以自动找到上游数据的schema。

| Parquet数据类型          | SeaTunnel数据类型                 |
|----------------------|-------------------------------|
| INT_8                | BYTE                          |
| INT_16               | SHORT                         |
| DATE                 | DATE                          |
| TIMESTAMP_MILLIS     | TIMESTAMP                     |
| INT64                | LONG                          |
| INT96                | TIMESTAMP                     |
| BINARY               | BYTES                         |
| FLOAT                | FLOAT                         |
| DOUBLE               | DOUBLE                        |
| BOOLEAN              | BOOLEAN                       |
| FIXED_LEN_BYTE_ARRAY | TIMESTAMP<br/> DECIMAL        |
| DECIMAL              | DECIMAL                       |
| LIST(STRING)         | STRING_ARRAY_TYPE             |
| LIST(BOOLEAN)        | BOOLEAN_ARRAY_TYPE            |
| LIST(TINYINT)        | BYTE_ARRAY_TYPE               |
| LIST(SMALLINT)       | SHORT_ARRAY_TYPE              |
| LIST(INT)            | INT_ARRAY_TYPE                |
| LIST(BIGINT)         | LONG_ARRAY_TYPE               |
| LIST(FLOAT)          | FLOAT_ARRAY_TYPE              |
| LIST(DOUBLE)         | DOUBLE_ARRAY_TYPE             |
| Map<K,V>             | MapType，K和V的类型将转换为SeaTunnel类型 |
| STRUCT               | SeaTunnelRowType              |

## 选项

| 名称                              | 类型      | 是否必需 | 默认值                                                   | 描述                                                                                                                                                                                                                                                                                                                    |
|---------------------------------|---------|------|-------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| path                            | string  | 是    | -                                                     | 需要读取的s3路径，可以有子路径，但子路径需要满足一定的格式要求。具体要求可以参考"parse_partition_from_path"选项                                                                                                                                                                                                                                                |
| file_format_type                | string  | 是    | -                                                     | 文件类型，支持以下文件类型：`text` `csv` `parquet` `orc` `json` `excel` `xml` `binary` `markdown` `pdf`                                                                                                                                                                                                                                   |
| bucket                          | string  | 是    | -                                                     | s3文件系统的bucket地址，例如：`s3n://seatunnel-test`，如果您使用`s3a`协议，此参数应为`s3a://seatunnel-test`。                                                                                                                                                                                                                                   |
| fs.s3a.endpoint                 | string  | 是    | -                                                     | fs s3a端点                                                                                                                                                                                                                                                                                                              |
| fs.s3a.aws.credentials.provider | string  | 是    | com.amazonaws.auth.InstanceProfileCredentialsProvider | 透传给 Hadoop 的 S3A 凭据提供程序的全限定类名。除了两个常用值 `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`（使用静态 `access_key`/`secret_key`）和 `com.amazonaws.auth.InstanceProfileCredentialsProvider`（默认值）之外，任何 classpath 上可用的 S3A 凭据提供程序类都可以使用，例如基于容器的 `com.amazonaws.auth.ContainerCredentialsProvider` 或自定义提供程序。该类必须实现 `com.amazonaws.auth.AWSCredentialsProvider` 接口，并提供 Hadoop 3.1.4 支持的任一创建方式：公共 `(java.net.URI, org.apache.hadoop.conf.Configuration)` 构造器、公共 `(org.apache.hadoop.conf.Configuration)` 构造器、返回 `AWSCredentialsProvider` 的公共静态无参 `getInstance()` 工厂方法，或公共无参构造器。支持 Hadoop 风格的逗号或换行分隔的提供程序链，且每个类都会被独立校验。该提供程序 jar 必须存在于**每个**集群节点的运行时 classpath 中（例如放在 `${SEATUNNEL_HOME}/lib` 下），而不仅仅是提交作业的节点。共享/多租户集群的运维者请注意：此选项允许作业编写者按类名加载类，因此请相应地限制作业提交权限。有关凭据提供程序的更多信息，您可以查看[Hadoop AWS文档](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html#Simple_name.2Fsecret_credentials_with_SimpleAWSCredentialsProvider.2A) |
| read_columns                    | list    | 否    | -                                                     | 数据源的读取列列表，用户可以使用它来实现字段投影。支持列投影的文件类型如下所示：`text` `csv` `parquet` `orc` `json` `excel` `xml`。如果用户想在读取`text` `json` `csv`文件时使用此功能，必须配置"schema"选项。                                                                                                                                                                         |
| read_partitions | list | 否 | - | 用户希望读取的分区列表，例如 `["year=2024"]`。设置后仅读取这些分区。 |
| access_key                      | string  | 否    | -                                                     | 仅在`fs.s3a.aws.credentials.provider = org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`时使用                                                                                                                                                                                                                        |
| secret_key                      | string  | 否    | -                                                     | 仅在`fs.s3a.aws.credentials.provider = org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`时使用                                                                                                                                                                                                                        |
| hadoop_s3_properties            | map     | 否    | -                                                     | 如果您需要添加其他选项，可以在此处添加并参考此[链接](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)                                                                                                                                                                                                             |
| delimiter/field_delimiter       | string  | 否    | \001                                                  | 字段分隔符，用于告诉连接器在读取文本文件时如何切分字段。默认`\001`，与hive的默认分隔符相同。                                                                                                                                                                                                                                                                   |
| row_delimiter                   | string  | 否    | \n                                                    | 行分隔符，用于告诉连接器在读取文本文件时如何切分行。默认`\n`。                                                                                                                                                                                                                                                                                     |
| parse_partition_from_path       | boolean | 否    | true                                                  | 控制是否从文件路径解析分区键和值。例如，如果您从路径`s3n://hadoop-cluster/tmp/seatunnel/parquet/name=tyrantlucifer/age=26`读取文件。文件中的每条记录数据都将添加这两个字段：name="tyrantlucifer"，age=26                                                                                                                                                                  |
| date_format                     | string  | 否    | yyyy-MM-dd                                            | 日期类型格式，用于告诉连接器如何将字符串转换为日期，支持以下格式：`yyyy-MM-dd` `yyyy.MM.dd` `yyyy/MM/dd`。默认`yyyy-MM-dd`                                                                                                                                                                                                                                |
| datetime_format                 | string  | 否    | yyyy-MM-dd HH:mm:ss                                   | 日期时间类型格式，用于告诉连接器如何将字符串转换为日期时间，支持以下格式：`yyyy-MM-dd HH:mm:ss` `yyyy.MM.dd HH:mm:ss` `yyyy/MM/dd HH:mm:ss` `yyyyMMddHHmmss`                                                                                                                                                                                               |
| time_format                     | string  | 否    | HH:mm:ss                                              | 时间类型格式，用于告诉连接器如何将字符串转换为时间，支持以下格式：`HH:mm:ss` `HH:mm:ss.SSS`                                                                                                                                                                                                                                                            |
| skip_header_row_number          | long    | 否    | 0                                                     | 跳过前几行，但仅适用于 txt、csv 和 excel。例如，设置如下：`skip_header_row_number = 2`。然后 SeaTunnel 将跳过源文件的前 2 行                                                                                                                                                                                                                          |
| csv_use_header_line             | boolean | 否    | false                                                 | 是否使用标题行来解析文件，仅在file_format为`csv`且文件包含符合RFC 4180的标题行时使用                                                                                                                                                                                                                                                                |
| schema                          | config  | 否    | -                                                     | 上游数据的schema。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。                                                                                                                                                                                                                                                                                                          |
| tables_configs                 | list    | 否    | -                                                     | 用于定义多表任务。注意：与 OSS/Local/Hdfs 源不同，S3 源在当前选项规则下仍要求配置 `path`，`tables_configs` 并不替代 `path`。其他通用源端选项也可以在每一项内部按表设置。                                                                                                                              |
| sheet_name                      | string  | 否    | -                                                     | 读取工作簿的工作表，仅在file_format为excel时使用。                                                                                                                                                                                                                                                                                     |
| excel_use_header_line | boolean | 否 | false | 使用 Excel 第一行作为表头按列名映射字段，仅在 file_format_type 为 excel 时使用。 |
| excel_engine                    | string  | 否    | POI                                                   | 仅在 `file_format` 为 excel 时使用。支持的引擎包括 `POI` 和 `EasyExcel`。                                                                                                                                                                                                                                                                                       |
| poi_excel_max_file_size         | long    | 否    | 52428800                                              | 仅在 `file_format` 为 excel 且 `excel_engine` 为 POI 时使用。POI 引擎允许读取的最大 Excel 文件大小（默认 50 MB）。                                                                                                                                                                                                                                                                                       |
| markdown_rag_metadata_enabled | boolean | 否    | false                          | 读取 markdown 文件时是否追加面向 RAG 的元数据列。仅在 file_format_type 为 `markdown` 时有效。                                                                                                     |
| pdf_rag_metadata_enabled   | boolean | 否    | false                          | 读取 PDF 文件时是否追加面向 RAG 的元数据列。仅在 file_format_type 为 `pdf` 时有效。                                                                                                              |
| xml_row_tag                     | string  | 否    | -                                                     | 指定XML文件中数据行的标签名称，仅对XML文件有效。                                                                                                                                                                                                                                                                                           |
| xml_use_attr_format             | boolean | 否    | -                                                     | 指定是否使用标签属性格式处理数据，仅对XML文件有效。                                                                                                                                                                                                                                                                                           |
| compress_codec                  | string  | 否    | none                                                  |                                                                                                                                                                                                                                                                                                                       |
| archive_compress_codec          | string  | 否    | none                                                  |                                                                                                                                                                                                                                                                                                                       |
| enable_file_split               | boolean | 否    | false                                                 | 开启大文件拆分以提升并行度。仅支持 `text`/`csv`/`json`/`parquet` 且非压缩格式（`compress_codec=none` 且 `archive_compress_codec=none`）。                                                                                 |
| file_split_size                 | long    | 否    | 134217728                                             | `enable_file_split=true` 时生效，单位字节。`text`/`csv`/`json` 按 `file_split_size` 拆分并对齐到下一个 `row_delimiter`；`parquet` 以 RowGroup 为拆分单位，不会切开 RowGroup。                                                |
| encoding                        | string  | 否    | UTF-8                                                 |                                                                                                                                                                                                                                                                                                                       |
| parse_error_handle_way          | string  | 否    | FAIL                                                  | 某一行转换失败时的处理方式。`FAIL` 使任务失败，`SKIP` 跳过该行。仅支持 `text`、`json` 和 `csv`。 |
| null_format                     | string  | 否    | -                                                     | 当 `file_format_type` 为 `text` 或 `csv` 时使用。指定表示 null 的字段值。 对于配置了 `schema.columns[].defaultValue` 的 CSV，如果字段值匹配 `null_format`，或文件表头缺少该列，则使用配置的默认值。空 CSV 字段仍为 null，除非它与 `null_format` 匹配；未配置默认值的列保持原有行为。 CSV 默认值在创建读取器时转换为列类型。无法转换的默认值会导致作业失败，即使没有字段需要使用该默认值。DATE 和 TIMESTAMP 默认值可以使用与文件数据不同的受支持格式。 例如：`\N` |
| binary_chunk_size               | int     | 否    | 1024                                                  | 仅在file_format_type为binary时使用。读取二进制文件的块大小（以字节为单位）。默认为1024字节。较大的值可能会提高大文件的性能，但会使用更多内存。                                                                                                                                                                                                                                  |
| binary_complete_file_mode       | boolean | 否    | false                                                 | 仅在file_format_type为binary时使用。是否将完整文件作为单个块读取，而不是分割成块。启用时，整个文件内容将一次性读入内存。默认为false。                                                                                                                                                                                                                                      |
| discovery_mode                  | string  | 否    | once                                                  | 文件发现模式，支持 `once`（默认）和 `continuous`。continuous 模式会定期扫描路径并处理新增或变更对象，目前需要同时配置 `sync_mode=update` 和 `file_format_type=binary`。 |
| scan_interval                   | string  | 否    | 10S                                                   | `discovery_mode=continuous` 的轮询间隔，支持 `10S` 等简写和 `PT10S` 等 ISO-8601 格式。 |
| start_mode                      | string  | 否    | earliest                                              | 持续发现的初始扫描方式。`earliest` 会处理已有文件，`latest` 会忽略作业启动时已有文件，仅处理后续新增或变更。 |
| sync_mode                       | string  | 否    | full                                                  | 文件同步模式。`update` 会将源对象与 `target_path` 对比，只读取新增或变更对象，目前仅支持 binary 格式。 |
| target_path                     | string  | 否    | -                                                     | `sync_mode=update` 时必填，用于按相对路径进行对比，通常应与 sink 的 `path` 一致。 |
| target_hadoop_conf              | map     | 否    | -                                                     | `sync_mode=update` 时可选的目标文件系统 Hadoop 配置。 |
| update_strategy                 | string  | 否    | distcp                                                | update 模式的对比策略，支持 `distcp` 和 `strict`。 |
| compare_mode                    | string  | 否    | len_mtime                                             | update 模式的对比方式，支持 `len_mtime` 和 `checksum`；checksum 仅能与 `update_strategy=strict` 一起使用。 |
| update_compare_parallelism      | int     | 否    | 8                                                     | 目标对象元数据查询的最大并发数，有效范围为 `1-64`。 |
| update_compare_bulk_threshold   | int     | 否    | 0                                                     | 同一目标父目录的候选数达到正数阈值时改用一次目录枚举；`0` 表示关闭自动批量枚举。 |
| post_sync_action                | string  | 否    | none                                                  | 持续发现对象完成 checkpoint 后的可选动作，支持 `none`、`delete` 和 `backup`。 |
| backup_path                     | string  | 否    | -                                                     | `post_sync_action=backup` 时必填，且备份路径不能与源 `path` 重叠。 |
| retention_max_age               | string  | 否    | -                                                     | `backup_path` 中 SeaTunnel 备份对象的可选最大保留时间。 |
| retention_check_interval        | string  | 否    | 1H                                                    | 配置备份保留策略时的清理扫描间隔。 |
| file_filter_pattern             | string  | 否    |                                                       | 过滤模式，用于过滤文件。                                                                                                                                                                                                                                                                                                          |
| filename_extension              | string  | 否    | -                                                     | 过滤文件名扩展名，用于过滤具有特定扩展名的文件。例如：`csv` `.txt` `json` `.xml`。                                                                                                                                                                                                                                                                |
| file_filter_modified_start | string | 否 | - | 按照最后修改时间过滤文件。 要过滤的开始时间(包括改时间),时间格式是：`yyyy-MM-dd HH:mm:ss` |
| file_filter_modified_end | string | 否 | - | 按照最后修改时间过滤文件。 要过滤的结束时间(不包括改时间),时间格式是：`yyyy-MM-dd HH:mm:ss` |
| common-options                  |         | 否    | -                                                     | 数据源插件通用参数，请参考[数据源通用选项](../common-options/source-common-options.md)了解详情。                                                                                                                                                                                                                                                              |
| quote_char                      | string  | 否    | "                                                     | 用于包裹 CSV 字段的单字符，可保证包含逗号、换行符或引号的字段被正确解析。                                                                                                                                                                                                                                                                               |
| escape_char                     | string  | 否    | -                                                     | 用于在 CSV 字段内转义引号或其他特殊字符，使其不会结束字段。                                                                                                                                                                                                                                                                                      |
| metalake_type                   | string  | 否    | gravitino                                            | Metalake 服务类型，目前支持 `gravitino`。                                                                                                                                                                                                                                                 |
| recursive_file_scan             | boolean | 否    | true                                                  | 是否递归扫描子目录。 如果设置为 `false`，将忽略子目录，仅扫描指定路径下的文件。                                                                                                                                                                                                                                                                          |
| sort_files_by_modification_time | boolean | 否 | false               | 是否按修改时间降序排序文件。启用此选项后，在读取不断演化的 schema 时可确保 schema 推断使用最新的文件。                                                                                                                      |

### delimiter/field_delimiter [string]

**delimiter**参数将在2.3.5版本后弃用，请使用**field_delimiter**代替。

### row_delimiter [string]

仅在 file_format 为 text 时需要配置。

行分隔符，用于告诉连接器如何分割行。

默认 `\n`。

### quote_char [string]

用于包裹 CSV 字段的单字符，可保证包含逗号、换行符或引号的字段被正确解析。

### escape_char [string]

用于在 CSV 字段内转义引号或其他特殊字符，使其不会结束字段。

### recursive_file_scan [boolean]

是否递归扫描子目录。
如果设置为 `false`，将忽略子目录，仅扫描指定路径下的文件。

### sort_files_by_modification_time [boolean]

是否按修改时间降序排序文件。默认值为 `false`。
启用后，文件将按修改时间排序（最新的在前）。适用于以下场景：
- 读取具有不断演化的 schema 的文件，且希望 schema 推断使用最新的文件
- 需要按时间顺序处理文件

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

### file_filter_pattern [string]

文件过滤模式，用于过滤文件。若只想根据文件名称筛选，则直接写文件名称的正则；若同时想根据文件目录进行过滤，则表达式以`path`起始。

该模式遵循标准正则表达式。详情请参考 [正则表达式](https://en.wikipedia.org/wiki/Regular_expression)。
以下是一些示例。

若`path`为`/data/seatunnel`,且文件结构示例：
```
/data/seatunnel/20241001/report.txt
/data/seatunnel/20241007/abch202410.csv
/data/seatunnel/20241002/abcg202410.csv
/data/seatunnel/20241005/old_data.csv
/data/seatunnel/20241012/logo.png
```
匹配规则示例：

**示例1**：*匹配所有.txt文件*，正则表达式：
```
.*.txt
```
此示例匹配的结果是：
```
/data/seatunnel/20241001/report.txt
```
**示例2**：*匹配所有以abc开头的文件*，正则表达式：
```
abc.*
```
此示例匹配的结果是：
```
/data/seatunnel/20241007/abch202410.csv
/data/seatunnel/20241002/abcg202410.csv
```
**示例3**：*匹配20241007文件夹下所有以 abc 开头的文件，且第四个字符为 h 或 g*，正则表达式：
```
/data/seatunnel/20241007/abc[h,g].*
```
此示例匹配的结果是：
```
/data/seatunnel/20241007/abch202410.csv
```
**示例4**：*匹配以202410开头的第三级文件夹和以.csv结尾的文件*，正则表达式：
```
/data/seatunnel/202410\d*/.*.csv
```
此示例匹配的结果是：
```
/data/seatunnel/20241007/abch202410.csv
/data/seatunnel/20241002/abcg202410.csv
/data/seatunnel/20241005/old_data.csv
```

### enable_file_split [boolean]

开启大文件拆分功能，默认 false。仅支持 `csv`/`text`/`json`/`parquet` 且非压缩格式（`compress_codec=none` 且 `archive_compress_codec=none`）。

- `text`/`csv`/`json`：按 `file_split_size` 拆分并对齐到下一个 `row_delimiter`，避免切开一行/一条记录。
- `parquet`：以 RowGroup 为逻辑拆分单位，不会切开 RowGroup。

**使用建议**
- 适合：读取少量大文件，并希望通过更高并行度提升吞吐。
- 不建议：读取大量小文件，或并行度较低的场景（拆分会带来额外的枚举/调度开销）。

**限制说明**
- 不支持压缩文件（`compress_codec` != `none`）或归档文件（`archive_compress_codec` != `none`），会自动回退为不拆分，并打印 WARN 日志提示。
- 对于 `text`/`csv`/`json`，实际 split 的大小可能略大于 `file_split_size`（因为需要对齐到下一个 `row_delimiter`）。
- 对于 `json`，仅支持 JSON Lines（每行一个 JSON 对象）的切分读取。
- 启用切分后，数据全局顺序不保证（split 可能并行处理导致输出顺序交错）。如需严格有序，请设置 `parallelism=1` 或关闭切分。

### file_split_size [long]

`enable_file_split=true` 时生效，单位字节。默认 128MB（134217728）。

**调优建议**
- 建议从默认值（128MB）开始：如果并行度未充分利用可适当调小；如果 split 数量过多可适当调大。
- 经验公式：`file_split_size ≈ file_size / 期望并行度`。

### compress_codec [string]

文件的压缩编解码器，支持的详细信息如下所示：

- txt: `lzo` `none`
- json: `lzo` `none`
- csv: `lzo` `none`
- orc/parquet:
  自动识别压缩类型，无需额外设置。

### archive_compress_codec [string]

归档文件的压缩编解码器，支持的详细信息如下所示：

| archive_compress_codec | file_format | archive_compress_suffix |
|------------------------|------------|-------------------------|
| ZIP                    | txt,json,csv,excel,xml | .zip                    |
| TAR                    | txt,json,csv,excel,xml | .tar                    |
| TAR_GZ                 | txt,json,csv,excel,xml | .tar.gz                 |
| GZ                     | txt,json,csv,excel,xml | .gz                     |
| NONE                   | all                | .*                      |

注意：gz压缩的excel文件需要压缩原始文件或指定文件后缀，例如e2e.xls ->e2e_test.xls.gz

### encoding [string]

仅在file_format_type为json、text、csv、xml时使用。
要读取的文件的编码。此参数将由`Charset.forName(encoding)`解析。

### binary_chunk_size [int]

仅在file_format_type为binary时使用。

读取二进制文件的块大小（以字节为单位）。默认为1024字节。较大的值可能会提高大文件的性能，但会使用更多内存。

### binary_complete_file_mode [boolean]

仅在file_format_type为binary时使用。

是否将完整文件作为单个块读取，而不是分割成块。启用时，整个文件内容将一次性读入内存。默认为false。

### file_format_type [string]

文件类型，支持以下文件类型：

`text` `csv` `parquet` `orc` `json` `excel` `xml` `binary` `markdown` `pdf`

:::caution

出于安全考虑(XXE 加固), 包含 `<!DOCTYPE ...>` 声明的 XML 文件(`file_format_type = xml`)——即使是仅定义内部实体、不引用外部资源的良性声明——现在会被拒绝并抛出 `FILE_READ_FAILED` 错误。该行为没有配置项可以恢复为旧版本的处理方式。如果您的 XML 文件由某些工具导出并带有 `DOCTYPE` 头，请在使用 SeaTunnel 读取前将其移除或做预处理。

:::

如果您将文件类型指定为 `markdown`，SeaTunnel 可以解析 markdown 文件并提取结构化数据。
markdown 解析器提取各种元素，包括标题、段落、列表、代码块、表格等。
每个提取出的元素都会转换为一条文档元素结构化记录，schema 如下：
- `element_id`：元素的唯一标识符
- `element_type`：元素类型（Heading、Paragraph、ListItem 等）
- `heading_level`：标题级别（1-6，非标题元素为 null）
- `text`：元素的文本内容
- `page_number`：页码（默认：1）
- `position_index`：文档中的位置索引
- `parent_id`：父元素的 ID
- `child_ids`：直接子元素的 ID，类型为 `ARRAY<STRING>`；叶子元素为空数组

当 `markdown_rag_metadata_enabled` 或 `pdf_rag_metadata_enabled` 设置为 `true` 时，SeaTunnel 会针对对应文件类型在 `child_ids` 之后追加以下 RAG 元数据字段：
- `source_uri`：源文件路径或 URI
- `document_id`：由 `source_uri` 派生的稳定文档标识符
- `chunk_id`：由文档标识、chunk 顺序和内容哈希派生的稳定 chunk 标识符
- `chunk_index`：解析后文档中的一基 chunk 顺序
- `content_hash`：已输出 `text` 值的 SHA-256 哈希

启用该选项并读取有界 Markdown 文件时，source enumerator 会使用相同的 `document_id` 哈希分配整文件 split，使同一文档派生的所有行留在同一个 source 路由 bucket 中。禁用该选项时，默认的轮询 split 分配行为保持不变。

该选项默认值为 `false`，因此只有显式启用后才会改变原始 Markdown schema。

当 `markdown_rag_metadata_enabled=true` 时，每个 Markdown 行还会在 row options 中携带四个 Knowledge Sync 逻辑元数据值，source 也会在 metadata schema 中声明相同 Key：

- `SourceUri`：不含凭据的逻辑来源路径或 URI
- `DocumentId`：`doc_` 加逻辑 `SourceUri` 的 UTF-8 字节的小写 SHA-256
- `DocumentHash`：UTF-8 解码前实际读取到的精确来源字节的小写 SHA-256
- `ChunkHash`：当前 Markdown 输出行 `text` 的 UTF-8 字节的小写 SHA-256（null 按空字符串处理）；其值等于物理 `content_hash`

本地路径和有效 `file:` URI 沿用现有的本地路径归一化。对于分层远程 URI，逻辑 `SourceUri` 保留 scheme、host、显式端口和 path，移除 user info、完整 query 和 fragment，并将 scheme 与 host 转为小写。仅通过 query 区分资源时，必须改用稳定且不敏感的 path。

五个物理 RAG 字段、现有计算公式和路由行为均保持不变。因此，对于带签名或凭据的远程 URI，逻辑与物理 `document_id` 可能不同。请通过 [Metadata transform](../../transforms/metadata.md) 将逻辑 `SourceUri` 和 `DocumentId` 投影到 `ks_source_uri`、`ks_document_id` 等不冲突的别名。

逻辑 `ChunkHash` 只描述 Markdown source 直接输出的当前行。如果下游 transform 修改文本或把一行展开为多个 chunk，则必须在 lifecycle sink 前重新计算最终 `ChunkHash`、`ChunkId` 和 `ChunkIndex`。该 bridge 不实现增量比较、writer affinity、过期 chunk 删除或 tombstone。

注意：Markdown 格式仅支持读取，不支持写入。

如果您将文件类型指定为 `pdf`，SeaTunnel 可以解析 PDF 文件并提取结构化的文档元素。
PDF 使用与上文相同的文档元素 schema。
对于 PDF 输入，启用 `pdf_rag_metadata_enabled` 即可追加上文所述的 RAG 元数据字段。

PDF 特有的解析行为如下：

- **有大纲**：提取 `heading`（标题）、`paragraph`（段落）、`image`（图片）和 `link`（链接）元素。标题从大纲结构中派生，元素按照文档的逻辑结构组织为父子层级关系。
- **无大纲**：仅提取 `paragraph`（段落）和 `image`（图片）元素，以扁平结构呈现，不包含层级关系。
- `element_type` 在 PDF 场景下可能为 `heading`、`paragraph`、`image` 或 `link`。

注意：仅支持单栏（从上到下）PDF 布局。不支持多栏布局（例如并排的双栏文档），可能会产生不正确的文本顺序。

### schema [config]

文件格式类型为 `json`、`excel` 或 `xml` 时必须配置；`text` 可选，未配置时每个输入行会被读取为一个 string 类型的 `content` 字段；`csv` 同样可选，但读取器仍按 CSV 解析该行并把各字段映射到输出列，未配置 schema 时只有该行的第一个字段会写入 `content` 字段，需要全部字段时请显式配置 schema。`parquet`、`orc` 和 `binary` 格式不支持自定义 schema，schema 会从文件元数据中读取。

上游数据的 schema 信息。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。

#### metadata_table_id [string]

元数据服务中的表标识符，用于获取表结构。对于 Gravitino，格式应为 `{catalog}.{database}.{table}`，例如 `mysql-catalog.test_db.users`。

当指定此参数时，连接器将从外部元数据服务获取表结构，而不是使用手动定义的 `columns`。

> 当使用 Gravitino 作为元数据源时，Gravitino 的列类型会自动转换为 SeaTunnel 数据类型。详细的类型映射信息请参考 [Gravitino 类型映射](../../introduction/concepts/gravitino-type-mapping.md)。

更多信息请参考 [元数据 SPI](../../introduction/concepts/metadata-spi.md)。

## 持续发现

`discovery_mode=continuous` 会让流式作业保持运行，并定期轮询 S3 中的新增或变更对象。该模式使用现有文件对比逻辑，不消费 S3 事件通知，也不会为对象删除或覆盖生成 changelog 行。

持续发现目前需要同时配置 `file_format_type="binary"` 和 `sync_mode="update"`。`target_path` 应与 sink 的基础 `path` 一致，以便源端跳过未变化对象。默认的 `discovery_mode="once"` 会保持原有有界读取行为。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  S3File {
    path = "/watch/source"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint = "s3.amazonaws.com"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "binary"

    discovery_mode = "continuous"
    scan_interval = "10S"
    start_mode = "earliest"
    sync_mode = "update"
    target_path = "/watch/target"
  }
}

sink {
  S3File {
    path = "/watch/target"
    tmp_path = "/watch/tmp"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint = "s3.amazonaws.com"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "binary"
  }
}
```

## 示例

1. 在此示例中，我们从s3路径`s3a://seatunnel-test/seatunnel/text`读取数据，此路径中的文件类型是orc。
   我们使用`org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`进行身份验证，因此需要`access_key`和`secret_key`。
   文件中的所有列都将被读取并发送到接收器。

```
# 定义运行时环境
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  S3File {
    path = "/seatunnel/text"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    bucket = "s3a://seatunnel-test"
    file_format_type = "orc"
  }
}

transform {
  # 如果您想获取有关如何配置seatunnel和查看转换插件完整列表的更多信息，
    # 请访问 https://seatunnel.apache.org/docs/transforms
}

sink {
  Console {}
}
```

2. 使用`InstanceProfileCredentialsProvider`进行身份验证
   S3中的文件类型是json，因此需要配置schema选项。

```hocon

  S3File {
    path = "/seatunnel/json"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
    file_format_type = "json"
    schema {
      fields {
        id = int
        name = string
      }
    }
  }

```

3. 使用`InstanceProfileCredentialsProvider`进行身份验证
   S3中的文件类型是json，有五个字段（`id`、`name`、`age`、`sex`、`type`），因此需要配置schema选项。
   在此作业中，我们只需要将`id`和`name`列发送到mysql。

```
# 定义运行时环境
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  S3File {
    path = "/seatunnel/json"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
    file_format_type = "json"
    read_columns = ["id", "name"]
    schema {
      fields {
        id = int
        name = string
        age = int
        sex = int
        type = string
      }
    }
  }
}

transform {
  # 如果您想获取有关如何配置seatunnel和查看转换插件完整列表的更多信息，
    # 请访问 https://seatunnel.apache.org/docs/transforms
}

sink {
  Console {}
}
```

### 过滤文件

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  S3File {
    path = "/seatunnel/json"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
    file_format_type = "json"
    read_columns = ["id", "name"]
    // 文件示例 abcD2024.csv
    file_filter_pattern = "abc[DX]*.*"
  }
}

sink {
  Console {
  }
}
```

### 使用 STS AssumeRole 读取（跨账号或联邦身份）

如果作业需要读取另一个 AWS 账号拥有的 bucket，或者通过 STS 切换 IAM 角色，可以把 AssumeRole 颁发的临时会话凭证通过 `hadoop_s3_properties` 传给连接器，并配合自定义凭据 provider 使用。

```hocon
source {
  S3File {
    path = "/cross-account/prefix"
    bucket = "s3a://target-bucket"
    fs.s3a.endpoint = "s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
    hadoop_s3_properties = {
      "fs.s3a.access.key"     = "<assumed-role-access-key>"
      "fs.s3a.secret.key"     = "<assumed-role-secret-key>"
      "fs.s3a.session.token"  = "<assumed-role-session-token>"
    }
    file_format_type = "parquet"
  }
}
```

对于 AWS SSO / Profile 这类 provider，只需要把 provider 类换成 `com.amazonaws.auth.profile.ProfileCredentialsProvider`，并在 `hadoop_s3_properties` 里配置 `fs.s3a.profile`、`fs.s3a.credentialsFile` 等 provider 特定键。完整的 `fs.s3a.*` 键集合参见 [Hadoop AWS](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html) 文档。

## 容器环境中的凭据提供程序

在容器环境（Kubernetes、ECS、EKS、Docker）中运行 SeaTunnel 时，S3File 连接器接受任何实现 `com.amazonaws.auth.AWSCredentialsProvider` 接口且在 classpath 上可用的全限定 S3A 凭据提供程序类。`fs.s3a.aws.credentials.provider` 选项在配置解析时进行验证（当类在构建配置的节点上可解析时）：类必须实现 AWS 凭据提供程序接口，且不能是抽象类。当类无法解析时（例如，提供程序 JAR 仅在 worker 节点上可用），验证将延迟到实际运行 S3A 的 worker 节点上的运行时进行。

### 支持的凭据提供程序

| 提供程序 | 类名 | 典型场景 |
|----------|------|----------|
| Simple AWSCredentials | `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` | 静态 access key / secret key |
| Instance Profile | `com.amazonaws.auth.InstanceProfileCredentialsProvider` | EC2 实例角色（默认） |
| Container | `com.amazonaws.auth.ContainerCredentialsProvider` | ECS 任务角色 |
| Default Chain | `com.amazonaws.auth.DefaultAWSCredentialsProviderChain` | 多源回退链 |
| 自定义 | 任何 `com.amazonaws.auth.AWSCredentialsProvider` 实现 | 用户自定义提供程序 |

### Kubernetes / EKS 配置

**EC2 节点实例角色（推荐）**：如果您的 EKS 工作节点具有包含 S3 权限的 EC2 实例配置文件，默认的 `InstanceProfileCredentialsProvider` 会自动从实例元数据服务解析凭据：

```hocon
S3File {
  bucket = "s3a://my-bucket"
  fs.s3a.endpoint = "s3.amazonaws.com"
  path = "/data/input"
  file_format_type = "parquet"
}
```

**通过 Kubernetes Secret 注入静态密钥（备选方案）**：如果实例角色不可用，从 Kubernetes Secret 注入凭据：

```hocon
S3File {
  bucket = "s3a://my-bucket"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
  access_key = "<from-k8s-secret>"
  secret_key = "<from-k8s-secret>"
  path = "/data/input"
  file_format_type = "parquet"
}
```

**DefaultAWSCredentialsProviderChain**：对于需要灵活部署的场景，默认链按顺序尝试多个凭据来源（环境变量 → 系统属性 → profile → 容器 → 实例配置文件）：

```hocon
S3File {
  bucket = "s3a://my-bucket"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
  path = "/data/input"
  file_format_type = "parquet"
}
```

### ECS 任务角色

在 ECS 上运行时，ECS 代理会自动设置 `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` 环境变量：

```hocon
S3File {
  bucket = "s3a://my-bucket"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "com.amazonaws.auth.ContainerCredentialsProvider"
  path = "/data/input"
  file_format_type = "parquet"
}
```

### EKS IRSA

EKS IAM Roles for Service Accounts (IRSA) 需要 `WebIdentityTokenCredentialsProvider` 类。该类在较新的 AWS SDK v1.x 版本（如 1.11.5xx+）中可用，但 **不包含** 在 SeaTunnel 捆绑的旧版 AWS SDK v1.x（1.11.271）中。推荐以下替代方案：

1. **使用 EC2 节点实例角色** — 为 EKS 工作节点附加 IAM 角色，保持默认的 `InstanceProfileCredentialsProvider`。
2. **使用 `SimpleAWSCredentialsProvider`**，从 Kubernetes Secret 注入凭据。
3. **在所有集群节点** 的 `${SEATUNNEL_HOME}/lib` 中添加包含 `WebIdentityTokenCredentialsProvider` 的较新 AWS SDK JAR。

### 通过 `hadoop_s3_properties` 传递额外选项

对于 provider 特定的配置键（如 `fs.s3a.session.token`、`fs.s3a.assumed.role.arn`），使用 `hadoop_s3_properties` 映射：

```hocon
hadoop_s3_properties {
  "fs.s3a.session.token" = "<session-token>"
  "fs.s3a.assumed.role.arn" = "arn:aws:iam::123456789012:role/my-role"
}
```

连接器将这些键直接传递给 Hadoop S3A 配置。注意：连接器始终会用选项值覆盖 `fs.s3a.aws.credentials.provider` 键，因此无法通过 `hadoop_s3_properties` 覆盖它。

### 故障排查

**您可能会看到 `Factory initialize failed`（或类似的类加载）错误**：这通常意味着凭据提供程序类不在 classpath 上。请确保 provider JAR 存在于 **每个** 集群节点（不仅仅是提交节点）的 `${SEATUNNEL_HOME}/lib` 中。

**`No AWS Credentials provided by ...`**：配置的凭据提供程序无法解析凭据。请检查：
- `SimpleAWSCredentialsProvider`：验证 `access_key` 和 `secret_key` 已设置。
- `InstanceProfileCredentialsProvider`：验证 EC2 实例已附加 IAM 角色。
- `ContainerCredentialsProvider`：验证 `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` 环境变量已设置。

**配置解析时的 `IllegalArgumentException`**：类名格式错误或类未实现 `com.amazonaws.auth.AWSCredentialsProvider`。请验证全限定类名是否正确，以及类是否实现了所需的接口。

## 变更日志

<ChangeLog />
