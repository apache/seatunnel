import ChangeLog from '../changelog/connector-file-bos.md';

# BosFile

> BOS file source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [multimodal](../../introduction/concepts/connector-v2-features.md#multimodal)

  Use binary file format to read and write files in any format, such as videos, pictures, etc. In short, any files can be synchronized to the target place.

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)

  Read all the data in a split in a pollNext call. What splits are read will be saved in snapshot.

- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)
- [x] file format type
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

## Description

Read data from Baidu Cloud BOS (Baidu Object Storage) via the BOS HDFS SDK.

:::tip

If you use Spark/Flink, in order to use this connector you must ensure your Spark/Flink cluster already integrated Hadoop. The tested Hadoop version is 2.x.

If you use SeaTunnel Engine, Hadoop jars are bundled under `${SEATUNNEL_HOME}/lib`.

To use this connector you need to put `bos-hdfs-sdk` (>= 1.0.4-community) into `${SEATUNNEL_HOME}/lib`. Download: [bos-hdfs-sdk-1.0.4-community.jar.zip](https://sdk.bce.baidu.com/console-sdk/bos-hdfs-sdk-1.0.4-community.jar.zip). See `connector-file-bos/lib/README.md` for details.

:::

## Options

| name                       | type    | required | default value               |
|----------------------------|---------|----------|-----------------------------|
| path                       | string  | yes      | -                           |
| file_format_type           | string  | yes      | -                           |
| bucket                     | string  | yes      | -                           |
| access_key                 | string  | yes      | -                           |
| secret_key                 | string  | yes      | -                           |
| endpoint                   | string  | yes      | -                           |
| read_columns               | list    | no       | -                           |
| read_partitions | list | no | - |
| delimiter/field_delimiter  | string  | no       | \001                        |
| row_delimiter              | string  | no       | \n                          |
| parse_partition_from_path  | boolean | no       | true                        |
| skip_header_row_number     | long    | no       | 0                           |
| date_format                | string  | no       | yyyy-MM-dd                  |
| datetime_format            | string  | no       | yyyy-MM-dd HH:mm:ss         |
| time_format                | string  | no       | HH:mm:ss                    |
| schema                     | config  | no       | -                           |
| sheet_name                 | string  | no       | -                           |
| parse_error_handle_way     | string  | no       | FAIL                        |
| null_format                | string  | no       | -                           |
| excel_use_header_line      | boolean | no       | false                       |
| excel_engine               | string  | no       | POI                         |
| poi_excel_max_file_size    | long    | no       | 52428800                    |
| xml_row_tag                | string  | no       | -                           |
| xml_use_attr_format        | boolean | no       | -                           |
| csv_use_header_line        | boolean | no       | false                       |
| file_filter_pattern        | string  | no       | -                           |
| filename_extension         | string  | no       | -                           |
| compress_codec             | string  | no       | none                        |
| archive_compress_codec     | string  | no       | none                        |
| encoding                   | string  | no       | UTF-8                       |
| binary_chunk_size          | int     | no       | 1024                        |
| binary_complete_file_mode  | boolean | no       | false                       |
| common-options             |         | no       | -                           |
| file_filter_modified_start | string  | no       | -                           |
| file_filter_modified_end   | string  | no       | -                           |
| quote_char                 | string  | no       | "                           |
| escape_char                | string  | no       | -                           |
| recursive_file_scan        | boolean | no       | true                        |
| sort_files_by_modification_time | boolean | no       | false                       |
| enable_file_split          | boolean | no       | false                       |
| file_split_size            | long    | no       | 134217728                   |
| markdown_rag_metadata_enabled | boolean | no     | false                       |
| pdf_rag_metadata_enabled   | boolean | no       | false                       |
| discovery_mode             | string  | no       | once                        |
| scan_interval              | string  | no       | 10S                         |
| start_mode                 | string  | no       | earliest                    |
| sync_mode                  | string  | no       | full                        |
| target_path                | string  | no       | -                           |
| target_hadoop_conf         | map     | no       | -                           |
| update_strategy            | string  | no       | distcp                      |
| compare_mode               | string  | no       | len_mtime                   |
| update_compare_parallelism | int     | no       | 8                           |
| update_compare_bulk_threshold | int  | no       | 0                           |
| post_sync_action           | string  | no       | none                        |
| backup_path                | string  | no       | -                           |
| retention_max_age          | string  | no       | -                           |
| retention_check_interval   | string  | no       | 1H                          |

### path [string]

The source file path under the bucket.

### bucket [string]

The BOS bucket address, for example `bos://my-bucket`.

### access_key [string]

The Baidu Cloud BOS access key.

### secret_key [string]

The Baidu Cloud BOS secret key.

### endpoint [string]

The BOS endpoint, for example `http://bj.bcebos.com`.

### file_format_type [string]

Supported file types: `text`, `csv`, `parquet`, `orc`, `json`, `excel`, `xml`, `binary`, `markdown`, `pdf`.

### parse_error_handle_way [string]

How to handle a row that fails to be converted into a `SeaTunnelRow`. Supported values: `FAIL` (default) and `SKIP`.

- `FAIL`: the job fails on the first row that cannot be converted.
- `SKIP`: the row is skipped and the next row is read. The job does not fail and no retry is triggered.

Only `file_format_type` = `text`, `json` or `csv` supports `SKIP`. Using `SKIP` with any other format is rejected when the job is created.

**Behavior**
- `SKIP` only applies to converting an already-delimited record (a text line, a JSON line or a CSV record) into a row, for example a value that does not match its column type.
- The following still fail the job: I/O, charset and decompression errors, configuration and schema errors, CSV parser errors (for example an unterminated quote), and failures after the row is converted (column projection, partition merge, writing to the downstream).
- For each split, the log contains a `WARN` line for each of the first 10 skipped rows (file name, split start offset, row number in the split and exception class; never the row content or the exception message) and one summary line with the skipped and emitted row counts.
- For archive files (`archive_compress_codec` != `none`), the counts, the 10-line cap and the summary apply to each archive entry instead of the whole split, because every entry is read separately.

**Limitations**
- `SKIP` can produce no output. If the schema, the format or the delimiter does not match the data, every row can fail to convert and the job still succeeds with an empty result. Do not use `SKIP` where an empty result would be destructive, for example when the sink overwrites or truncates its target.
- `SKIP` only skips rows that are detected as failing and is not a data-integrity guarantee. A record cut by a line break inside a value becomes several lines that are not necessarily invalid; for `text`, a missing trailing field is read as `null`. Use a `row_delimiter` that does not occur in the data for such files.
- The result does not depend on the `enable_file_split` setting.

### common options

Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.

## Continuous Discovery

`discovery_mode=continuous` keeps a streaming job running and polls BOS for new or changed objects. This mode uses the existing file comparison path; it does not consume BOS event notifications and does not emit object delete events or changelog rows.

Continuous discovery currently requires `file_format_type="binary"` and `sync_mode="update"`. Set `target_path` to the same base path used by the sink so the source can skip unchanged objects. The default `discovery_mode="once"` preserves the existing bounded-source behavior.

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

## Example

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

### Transfer Binary File

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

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

### Filter File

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

## Changelog

<ChangeLog />
