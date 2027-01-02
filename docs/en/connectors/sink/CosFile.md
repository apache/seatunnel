import ChangeLog from '../changelog/connector-file-cos.md';

# CosFile

> COS file sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Output data to Tencent Cloud COS (Cloud Object Storage) file system using the Hadoop COS connector.

:::tip

If you use Spark/Flink, in order to use this connector you must ensure your Spark/Flink cluster already integrated Hadoop. The tested Hadoop version is 2.x.

If you use SeaTunnel Engine, the Hadoop jar is automatically integrated when you download and install SeaTunnel Engine. You can check the jar package under `${SEATUNNEL_HOME}/lib` to confirm this.

To use this connector you need to put `hadoop-cos-{hadoop.version}-{version}.jar` and `cos_api-bundle-{version}.jar` into `${SEATUNNEL_HOME}/lib` dir. Download: [Hadoop-Cos-release](https://github.com/tencentyun/hadoop-cos/releases). It only supports Hadoop version 2.6.5+ and COS API version 8.0.2+.

:::

## Key Features

- [x] [multimodal](../../introduction/concepts/connector-v2-features.md#multimodal)

  Use binary file format to read and write files in any format, such as videos, pictures, etc. In short, any files can be synchronized to the target place.

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)

  By default, we use 2PC commit to ensure `exactly-once`

- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [ ] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

- [x] file format type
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

## Options

| Name                                  | Type    | Required | Default                                    | Description                                                                                                                                                                     |
|---------------------------------------|---------|----------|--------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| path                                  | string  | yes      | -                                          | The target directory the sink writes to inside the bucket.                                                                                                                       |
| tmp_path                              | string  | no       | /tmp/seatunnel                             | The result file will write to a tmp path first and then use `mv` to submit tmp dir to target dir. Needs a COS dir.                                                                |
| bucket                                | string  | yes      | -                                          | The COS bucket address, for example `cosn://seatunnel-test-1259587829`.                                                                                                         |
| secret_id                             | string  | yes      | -                                          | The Tencent Cloud COS secret id.                                                                                                                                                 |
| secret_key                            | string  | yes      | -                                          | The Tencent Cloud COS secret key.                                                                                                                                               |
| region                                | string  | yes      | -                                          | The COS bucket region, for example `ap-chengdu`.                                                                                                                                 |
| custom_filename                       | boolean | no       | false                                      | Whether you need custom the filename.                                                                                                                                            |
| file_name_expression                  | string  | no       | "${transactionId}"                         | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format).                                                                                                                                          |
| filename_time_format                  | string  | no       | "yyyy.MM.dd"                               | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format).                                                                                                                                          |
| file_format_type                      | string  | no       | "csv"                                      | File format type, supported: `text`, `csv`, `parquet`, `orc`, `json`, `excel`, `xml`, `binary`, `canal_json`, `debezium_json`, `maxwell_json`.                                    |
| filename_extension                    | string  | no       | -                                          | Override the default file name extensions with custom file name extensions. E.g. `.xml`, `.json`, `dat`, `.customtype`                                                          |
| field_delimiter                       | string  | no       | '\001' for text and ',' for csv            | Only used when file_format_type is text and csv.                                                                                                                                |
| row_delimiter                         | string  | no       | "\n"                                       | Only used when file_format_type is `text`, `csv` and `json`.                                                                                                                    |
| have_partition                        | boolean | no       | false                                      | Whether you need processing partitions.                                                                                                                                         |
| partition_by                          | array   | no       | -                                          | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating.                                                                                                                                          |
| partition_dir_expression              | string  | no       | "${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/" | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating.                                                                                                                                          |
| is_partition_field_write_in_file      | boolean | no       | false                                      | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating.                                                                                                                                          |
| sink_columns                          | array   | no       |                                            | When this parameter is empty, all fields are sink columns.                                                                                                                      |
| is_enable_transaction                 | boolean | no       | true                                       | If `true`, data will not be lost or duplicated when written to the target directory. When `true`, `${transactionId}_` is automatically prefixed to the file name.                |
| batch_size                            | int     | no       | 1000000                                    | The maximum number of rows in a file. For SeaTunnel Engine the file row count is jointly decided by `batch_size` and `checkpoint.interval`.                                       |
| compress_codec                        | string  | no       | none                                       | The compress codec of files. Excel does not support any compression format.                                                                                                     |
| enable_header_write | boolean | no | false | Only used when file_format_type is text, csv. `false`: don't write header, `true`: write header. |
| common-options                        | object  | no       | -                                          | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                                      |
| max_rows_in_memory                    | int     | no       | -                                          | Only used when file_format_type is excel.                                                                                                                                       |
| sheet_max_rows                        | int     | no       | 1048576                                    | Only used when file_format_type is excel.                                                                                                                                       |
| sheet_name                            | string  | no       | Sheet0                      | Only used when file_format_type is excel.                                                                                                                                       |
| csv_string_quote_mode                 | enum    | no       | MINIMAL                                    | Only used when file_format is csv.                                                                                                                                              |
| xml_root_tag                          | string  | no       | RECORDS                                    | Only used when file_format is xml.                                                                                                                                              |
| xml_row_tag                           | string  | no       | RECORD                                     | Only used when file_format is xml.                                                                                                                                              |
| xml_use_attr_format | boolean | conditional | - | Only used when file_format is xml. Required when writing `xml` files. |
| single_file_mode                      | boolean | no       | false                                      | Each parallelism will only output one file. When this parameter is turned on, batch_size will not take effect. The output file name does not have a file block suffix.          |
| create_empty_file_when_no_data        | boolean | no       | false                                      | When there is no data synchronization upstream, the corresponding data files are still generated.                                                                               |
| parquet_avro_write_timestamp_as_int96 | boolean | no       | false                                      | Only used when file_format is parquet.                                                                                                                                          |
| parquet_avro_write_fixed_as_int96     | array   | no       | -                                          | Only used when file_format is parquet.                                                                                                                                          |
| encoding                              | string  | no       | "UTF-8"                                    | Only used when file_format_type is json,text,csv,xml.                                                                                                                           |
| merge_update_event                    | boolean | no       | false                                      | Only used when file_format_type is canal_json,debezium_json or maxwell_json. When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data |
| schema_evolution_enabled              | boolean | no       | false                                      | Enable schema evolution support for CDC pipelines. When true, ADD/DROP/RENAME/MODIFY column events from the source are applied to the sink without a job restart. Not supported for binary format. |
| date_format                            | enum | no       | YYYY_MM_DD | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Date type format, used to tell connector how to write date values. Supported formats (examples): YYYY_MM_DD / YYYY_M_D / YYYY_MM_DD_SPOT / YYYY_MM_DD_SLASH (pattern examples: `yyyy-MM-dd`, `yyyy/M/d`, `yyyy.MM.dd`, `yyyy/MM/dd`)|
| datetime_format                        | enum | no       | YYYY_MM_DD_HH_MM_SS | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Datetime type format, used to tell connector how to write datetime values. Supported formats (examples): YYYY_MM_DD_HH_MM_SS / YYYY_MM_DD_HH_MM_SS_SSSSSS / YYYY_MM_DD_HH_MM_SS_SPOT / YYYY_MM_DD_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SLASH / YYYY_M_D_HH_MM_ISO8601 / YYYY_M_D_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_NO_SPLIT / YYYY_MM_DD_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSSSSS_ISO8601 (pattern examples: `yyyy-MM-dd HH:mm:ss`, `yyyy.MM.dd HH:mm:ss`, `yyyy/MM/dd HH:mm:ss`, `yyyyMMddHHmmss`, ...)|
| time_format                            | enum | no       | HH_MM_SS | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Time type format, used to tell connector how to write time values. Supported formats (examples): HH_MM_SS / HH_MM_SS_SSS (pattern examples: `HH:mm:ss`, `HH:mm:ss.SSS`)|

### path [string]

The target directory the sink writes to. Combined with `bucket`, the actual COS path is `cosn://<bucket><path>`.

### bucket [string]

The bucket address of COS file system, for example: `cosn://seatunnel-test-1259587829`.

### secret_id [string]

The secret id of COS file system.

### secret_key [string]

The secret key of COS file system.

### region [string]

The COS bucket region, for example `ap-chengdu`.

### custom_filename [boolean]

Whether custom the filename.

### file_name_expression [string]

Only used when `custom_filename` is `true`.

`file_name_expression` describes the file expression which will be created into the `path`. We can add the variable `${now}` or `${uuid}` in the `file_name_expression`, like `test_${uuid}_${now}`,
`${now}` represents the current time, and its format can be defined by specifying the option `filename_time_format`.

Please note that, when `is_enable_transaction` is `true`, `file_name_expression` must contain `${transactionId}` (the default `file_name_expression` is `"${transactionId}"`); when it is `false`, a custom `file_name_expression` without `${transactionId}` is accepted. Setting it to `false` does not disable staging and committing on checkpoint.

### filename_time_format [string]

Only used when `custom_filename` is `true`.

When the format in the `file_name_expression` parameter is `xxxx-${now}` , `filename_time_format` can specify the time format of the path, and the default value is `yyyy.MM.dd`. The commonly used time formats are listed as follows:

| Symbol | Description        |
|--------|--------------------|
| y      | Year               |
| M      | Month              |
| d      | Day of month       |
| H      | Hour in day (0-23) |
| m      | Minute in hour     |
| s      | Second in minute   |

### file_format_type [string]

We supported as the following file types:

`text` `csv` `parquet` `orc` `json` `excel` `xml` `binary` `canal_json` `debezium_json` `maxwell_json`

Please note that, The final file name will end with the file_format_type's suffix, the suffix of the text file is `txt`.

### field_delimiter [string]

The separator between columns in a row of data. Only needed by `text` and `csv` file format.

### row_delimiter [string]

The separator between rows in a file. Only needed by `text`, `csv` and `json` file format.

### have_partition [boolean]

Whether you need processing partitions.

### partition_by [array]

Only used when `have_partition` is `true`.

Partition data based on selected fields.

### partition_dir_expression [string]

Only used when `have_partition` is `true`.

If the `partition_by` is specified, we will generate the corresponding partition directory based on the partition information, and the final file will be placed in the partition directory.

Default `partition_dir_expression` is `${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/`. `k0` is the first partition field and `v0` is the value of the first partition field.

### is_partition_field_write_in_file [boolean]

Only used when `have_partition` is `true`.

If `is_partition_field_write_in_file` is `true`, the partition field and the value of it will be write into data file.

For example, if you want to write a Hive Data File, Its value should be `false`.

### sink_columns [array]

Which columns need be written to file, default value is all the columns get from `Transform` or `Source`.
The order of the fields determines the order in which the file is actually written.

### is_enable_transaction [boolean]

If `is_enable_transaction` is true, we will ensure that data will not be lost or duplicated when it is written to the target directory.

Please note that, when `is_enable_transaction` is `true`, `file_name_expression` must contain `${transactionId}` (the default `file_name_expression` is `"${transactionId}"`); when it is `false`, a custom `file_name_expression` without `${transactionId}` is accepted. Setting it to `false` does not disable staging and committing on checkpoint.

Both `true` and `false` are accepted; `false` only relaxes the requirement that `file_name_expression` contains `${transactionId}`.

### batch_size [int]

The maximum number of rows in a file. For SeaTunnel Engine, the number of lines in the file is determined by `batch_size` and `checkpoint.interval` jointly decide. If the value of `checkpoint.interval` is large enough, sink writer will write rows in a file until the rows in the file larger than `batch_size`. If `checkpoint.interval` is small, the sink writer will create a new file when a new checkpoint trigger.

### compress_codec [string]

The compress codec of files and the details that supported as the following shown:

- txt: `lzo` `none`
- json: `lzo` `none`
- csv: `lzo` `none`
- orc: `lzo` `snappy` `lz4` `zlib` `zstd` `none`
- parquet: `lzo` `snappy` `lz4` `gzip` `brotli` `zstd` `none`

Tips: excel type does not support any compression format.

### common options

Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.

### max_rows_in_memory [int]

When File Format is Excel, the maximum number of data items that can be cached in the memory.

### sheet_max_rows [int]

When file format is Excel, the maximum number of rows per sheet.

### sheet_name [string]

Writer the sheet of the workbook.

### csv_string_quote_mode [enum]

When File Format is CSV, the string quote mode of CSV.

ARRAY, MAP and ROW columns are quoted in the `ALL` and `MINIMAL` modes when their value contains the field delimiter, a quote or a line break.

- ALL: All String fields will be quoted.
- MINIMAL: Quotes fields which contain special characters such as a the field delimiter, quote character or any of the characters in the line separator string.
- NONE: Never quotes fields. When the delimiter occurs in data, the printer prefixes it with the escape character. If the escape character is not set, format validation throws an exception.

### xml_root_tag [string]

Specifies the tag name of the root element within the XML file.

### xml_row_tag [string]

Specifies the tag name of the data rows within the XML file.

### xml_use_attr_format [boolean]

Specifies whether to process data using the tag attribute format. Required when writing `xml` files.

### parquet_avro_write_timestamp_as_int96 [boolean]

Support writing Parquet INT96 from a timestamp, only valid for parquet files.

### parquet_avro_write_fixed_as_int96 [array]

Support writing Parquet INT96 from a 12-byte field, only valid for parquet files.

### encoding [string]

Only used when file_format_type is json,text,csv,xml.
The encoding of the file to write. This param will be parsed by `Charset.forName(encoding)`.

### merge_update_event [boolean]

Only used when file_format_type is canal_json, debezium_json or maxwell_json.
When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data.

### schema_evolution_enabled [boolean]

:::warning

This connector's sink class currently extends `BaseFileSink` and does **not** implement `SupportSchemaEvolutionSink` / `SupportMultiTableSink` (only the LocalFile/HdfsFile/OssFile/S3File/FtpFile/SftpFile sinks extend `BaseMultipleTableFileSink`). Schema-evolution coordination at the sink action level and multi-table CDC writes are therefore not available for ObsFile; the example above shows a single-table pipeline. Set `schema-changes.enabled = false` at the CDC source if you rely on stable behavior here.

:::

When set to `true`, the file sink handles CDC schema change events (ADD COLUMN, DROP COLUMN, RENAME COLUMN, MODIFY COLUMN type) at runtime without requiring a job restart. On each schema change the current output file is closed and a new file is opened with the updated schema.

**Supported formats:** All file formats except `binary`. Enabling this option with `file_format_type = binary` will fail at job startup with a config validation error.

**Partition constraint:** When `have_partition = true`, dropping a column listed in `partition_by` is not allowed and will fail fast. Partition columns must remain stable across schema changes.

**When `schema_evolution_enabled = false` (default):** If the upstream CDC source has `schema-changes.enabled = true` and an `AlterTableEvent` arrives at the sink, the job will throw immediately with an actionable error:
> `Received AlterTableEvent but schema_evolution_enabled=false at this sink. Either set schema_evolution_enabled=true to handle schema changes, or set schema-changes.enabled=false at the CDC source to suppress them.`

Users on the default CDC source config (`schema-changes.enabled = false`) are completely unaffected.

**Known limitation:** Schema changes are not atomic with checkpointing. If the job crashes in the narrow window between file rotation and schema metadata update, rows written after restore may use the pre-change schema. This is a known architectural gap shared across other SeaTunnel sinks. For full restart-with-DDL correctness, a follow-up CDC source fix is required (tracked separately).

Example usage in a CDC pipeline:

```hocon
CosFile {
    path = "/tmp/cdc/events"
    bucket = "cosn://seatunnel-test-1259587829"
    secret_id = "xxxxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxxxx"
    region = "ap-chengdu"
    file_format_type = "parquet"
    schema_evolution_enabled = true
    have_partition = true
    partition_by = ["updated_at_month"]
}
```

## Example

For text file format with `have_partition`, `custom_filename` and `sink_columns`:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

sink {
  CosFile {
    path="/sink"
    bucket = "cosn://seatunnel-test-1259587829"
    secret_id = "xxxxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxxxx"
    region = "ap-chengdu"
    file_format_type = "text"
    field_delimiter = "\t"
    row_delimiter = "\n"
    have_partition = true
    partition_by = ["age"]
    partition_dir_expression = "${k0}=${v0}"
    is_partition_field_write_in_file = true
    custom_filename = true
    file_name_expression = "${transactionId}_${now}"
    filename_time_format = "yyyy.MM.dd"
    sink_columns = ["name","age"]
    is_enable_transaction = true
  }
}
```

For parquet file format with `have_partition` and `sink_columns`:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

sink {
  CosFile {
    path="/sink"
    bucket = "cosn://seatunnel-test-1259587829"
    secret_id = "xxxxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxxxx"
    region = "ap-chengdu"
    have_partition = true
    partition_by = ["age"]
    partition_dir_expression = "${k0}=${v0}"
    is_partition_field_write_in_file = true
    file_format_type = "parquet"
    sink_columns = ["name","age"]
  }
}
```

For orc file format simple config:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

sink {
  CosFile {
    path="/sink"
    bucket = "cosn://seatunnel-test-1259587829"
    secret_id = "xxxxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxxxx"
    region = "ap-chengdu"
    file_format_type = "orc"
  }
}
```

For canal_json format with `merge_update_event` (consolidating CDC updates):

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

sink {
  CosFile {
    path="/sink"
    bucket = "cosn://seatunnel-test-1259587829"
    secret_id = "xxxxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxxxx"
    region = "ap-chengdu"
    file_format_type = "canal_json"
    merge_update_event = true
  }
}
```

## Changelog

<ChangeLog />
