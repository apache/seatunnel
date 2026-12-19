import ChangeLog from '../changelog/connector-file-smb.md';

# SmbFile

> SMB file source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [multimodal](../../introduction/concepts/connector-v2-features.md#multimodal)

  Use binary file format to read and write files in any format, such as videos, pictures, etc. In short, any files can be synchronized to the target place.

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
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

Read data from SMB (Server Message Block) file shares. SMB is a network file sharing protocol that allows applications to read and write files on remote servers.

:::tip

If you use spark/flink, In order to use this connector, You must ensure your spark/flink cluster already integrated hadoop. The tested hadoop version is 2.x.

If you use SeaTunnel Engine, It automatically integrated the hadoop jar when you download and install SeaTunnel Engine. You can check the jar package under ${SEATUNNEL_HOME}/lib to confirm this.

:::

## Supported DataSource Info

| Datasource | Supported Versions |                                      Dependency                                       |
|------------|--------------------|----------------------------------------------------------------------------------------|
| SmbFile    | SMB2/SMB3          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-file-smb) |

## Data Type Mapping

The File does not have a specific type list, and we can indicate which SeaTunnel data type the corresponding data needs to be converted to by specifying the Schema in the config.

| SeaTunnel Data type |
|---------------------|
| STRING              |
| SHORT               |
| INT                 |
| BIGINT              |
| BOOLEAN             |
| DOUBLE              |
| DECIMAL             |
| FLOAT               |
| DATE                |
| TIME                |
| TIMESTAMP           |
| BYTES               |
| ARRAY               |
| MAP                 |

## Source Options

| Name                       | Type    | Required | default value                 | Description                                                                                                                                    |
|----------------------------|---------|----------|-------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|
| host                       | String  | Yes      | -                             | The SMB server host                                                                                                                            |
| port                       | Int     | No       | 445                           | The SMB server port                                                                                                                            |
| user                       | String  | Yes      | -                             | The SMB authentication username                                                                                                                |
| password                   | String  | No       | -                             | The SMB authentication password                                                                                                                |
| domain                     | String  | No       | (empty)                       | The SMB authentication domain (e.g. WORKGROUP)                                                                                                 |
| share                      | String  | Yes      | -                             | The SMB share name to connect to                                                                                                               |
| path                       | String  | Yes      | -                             | The source file path within the share                                                                                                          |
| tables_configs             | List    | No       | -                             | Used to define a multiple table task. Mutually exclusive with `path`. All other source options can also be set per table inside each item.                                                                       |
| file_format_type           | String  | Yes      | -                             | Supported file types: `text` `csv` `parquet` `orc` `json` `excel` `xml` `binary` `markdown` `pdf`                                             |
| file_filter_pattern        | String  | No       | -                             | Filter pattern, which used for filtering files.                                                                                                |
| delimiter/field_delimiter  | String  | No       | \001 for text and ',' for csv | Field delimiter, used to tell connector how to slice and dice fields when reading text files.                                                   |
| row_delimiter              | String  | No       | \n                            | Row delimiter, used to tell connector how to slice and dice rows when reading text files.                                                       |
| parse_partition_from_path  | Boolean | No       | true                          | Control whether parse the partition keys and values from file path                                                                              |
| date_format                | String  | No       | yyyy-MM-dd                    | Date type format                                                                                                                               |
| datetime_format            | String  | No       | yyyy-MM-dd HH:mm:ss          | Datetime type format                                                                                                                           |
| time_format                | String  | No       | HH:mm:ss                      | Time type format                                                                                                                               |
| skip_header_row_number     | Long    | No       | 0                             | Skip the first few lines, but only for the txt and csv.                                                                                        |
| schema                     | Config  | No       | -                             | The schema of upstream data                                                                                                                    |
| read_columns               | List    | No       | -                             | The read column list of the data source, user can use it to implement field projection.                                                        |
| read_partitions | list | no | - | The partitions that the user wants to read, e.g. `["year=2024"]`. When set, only these partitions are read. |
| sheet_name                 | String  | No       | -                             | Reader the sheet of the workbook, Only used when file_format is excel.                                                                         |
| excel_use_header_line      | Boolean | No       | false                         | Use the first Excel row as column headers for name-based mapping. Only used when file_format_type is excel.                                    |
| xml_row_tag                | String  | conditional | -                          | Specifies the tag name of the data rows within the XML file, only used when file_format is xml. Required when reading `xml` files.              |
| xml_use_attr_format        | Boolean | conditional | -                          | Specifies whether to process data using the tag attribute format, only used when file_format is xml. Required when reading `xml` files.         |
| csv_use_header_line | boolean | no | false | Whether to use the header line to parse the file, only used when the file_format is `csv` and the file contains the header line that match RFC 4180. |
| compress_codec             | String  | No       | None                          | The compress codec of files                                                                                                                    |
| archive_compress_codec     | String  | No       | none                          | Which archive compress codec the files used. Supported: `none` `zip` `tar` `tar.gz` `gz`. |
| encoding                   | String  | No       | UTF-8                         | The encoding of the file to read                                                                                                               |
| parse_error_handle_way     | String  | No       | FAIL                          | How to handle a row that fails to be converted. `FAIL` fails the job, `SKIP` skips the row. Only supported for `text`, `json` and `csv`. |
| null_format                | String  | No       | -                             | Used when `file_format_type` is `text` or `csv`. Defines which field value represents null. For CSV with a configured `schema.columns[].defaultValue`, a matching `null_format` value or a column absent from the file header uses that default. An empty CSV field still produces null unless it matches `null_format`; columns without a default keep their existing behavior. CSV defaults are converted to the column type when the reader is created. A default that cannot be converted fails the job even if no field needs it. DATE and TIMESTAMP defaults may use a different supported format from the file data. e.g. `\N` |
| binary_chunk_size | int | no | 1024 | Only used when file_format_type is binary. The chunk size (in bytes) for reading binary files. Larger values may improve performance for large files but use more memory. |
| binary_complete_file_mode | boolean | no | false | Only used when file_format_type is binary. Whether to read the complete file as a single chunk instead of splitting into chunks. |
| filename_extension         | String  | No       | -                             | Filter filename extension, which used for filtering files with specific extension. Example: `csv` `.txt` `json` `.xml`.                        |
| excel_engine               | String  | No       | POI                           | Only used when file_format is excel. Supported engines are `POI` and `EasyExcel`.                                                              |
| poi_excel_max_file_size    | Long    | No       | 52428800                      | Only used when file_format is excel and excel_engine is POI. The maximum Excel file size in bytes (default 50 MB).                             |
| markdown_rag_metadata_enabled | Boolean | No    | false                         | Whether to append RAG-oriented metadata columns when reading markdown files. Only valid when file_format_type is markdown.                     |
| pdf_rag_metadata_enabled   | Boolean | No       | false                         | Whether to append RAG-oriented metadata columns when reading PDF files. Only valid when file_format_type is pdf.                               |
| quote_char                 | String  | No       | "                             | A single character that encloses CSV fields, allowing fields with commas, line breaks, or quotes to be read correctly.                          |
| escape_char                | String  | No       | -                             | A single character that allows the quote or other special characters to appear inside a CSV field without ending the field.                     |
| metalake_type              | String  | No       | gravitino                     | The type of metalake service, currently supports `gravitino`.                                                                                   |
| discovery_mode             | String  | No       | once                          | File discovery mode. Supported values: `once` (default), `continuous`. When `continuous`, the source keeps scanning the path at runtime.        |
| scan_interval              | String  | No       | 10S                           | Only used when `discovery_mode=continuous`. Scan interval for periodic discovery.                                                               |
| start_mode                 | String  | No       | earliest                      | Only used when `discovery_mode=continuous`. Supported values: `earliest` (default), `latest`.                                                  |
| sync_mode                  | String  | No       | full                          | File sync mode. Supported values: `full`, `update`. When `update`, only reads new/changed files (currently only supports binary format).        |
| target_path                | String  | No       | -                             | Only used when `sync_mode=update`. Target base path used for comparison.                                                                       |
| target_hadoop_conf         | Map     | No       | -                             | Only used when `sync_mode=update`. Extra Hadoop configuration for target filesystem.                                                           |
| update_strategy            | String  | No       | distcp                        | Only used when `sync_mode=update`. Supported values: `distcp` (default), `strict`.                                                             |
| compare_mode               | String  | No       | len_mtime                     | Only used when `sync_mode=update`. Supported values: `len_mtime` (default), `checksum` (only valid when `update_strategy=strict`).             |
| update_compare_parallelism | Int     | No       | 8                             | Maximum parallelism for sparse target metadata lookups. Valid range: 1-64.                                                                     |
| update_compare_bulk_threshold | Int  | No       | 0                             | Switches comparison to directory listing when candidate count reaches the threshold. `0` disables.                                             |
| post_sync_action           | String  | No       | none                          | Post-sync action in `discovery_mode=continuous`. Supported values: `none` (default), `delete`, `backup`.                                       |
| backup_path                | String  | No       | -                             | Backup destination base path when `post_sync_action=backup`. Must not overlap with `path`.                                                     |
| retention_max_age          | String  | No       | -                             | Optional retention age for backup files, only valid when `post_sync_action=backup`.                                                            |
| retention_check_interval   | String  | No       | 1H                            | Retention scan interval, only effective when `post_sync_action=backup` and `retention_max_age` is configured.                                  |
| recursive_file_scan        | Boolean | No       | true                          | Whether to scan subdirectories recursively. If `false`, subdirectories will be ignored.                                                        |
| file_filter_modified_start | string | no | - | File modification time filter. The connector will filter files based on the last modification start time (inclusive). Default format: `yyyy-MM-dd HH:mm:ss`. |
| file_filter_modified_end | string | no | - | File modification time filter. The connector will filter files based on the last modification end time (exclusive). Default format: `yyyy-MM-dd HH:mm:ss`. |
| sort_files_by_modification_time | boolean | no | false | Sort files by modification time in descending order. Enable this when reading evolving schemas to ensure schema inference uses the latest file. |
| common-options             |         | No       | -                             | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.               |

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

## How to Create a SMB Data Synchronization Job

The following example demonstrates how to create a data synchronization job that reads data from a SMB share and prints it on the local client:

```bash
# Set the basic configuration of the task to be performed
env {
  parallelism = 1
  job.mode = "BATCH"
}

# Create a source to connect to SMB
source {
  SmbFile {
    host = "192.168.1.100"
    port = 445
    user = seatunnel
    password = pass
    domain = "WORKGROUP"
    share = "data"
    path = "/reports/json"
    file_format_type = "json"
    plugin_output = "smb"
    schema = {
      fields {
        c_string = string
        c_boolean = boolean
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_date = date
        c_timestamp = timestamp
      }
    }
  }
}

# Console printing of the read SMB data
sink {
  Console {
    parallelism = 1
  }
}
```

### Multiple Table

```hocon
SmbFile {
  tables_configs = [
    {
      schema {
        table = "student"
        fields {
          name = string
          age = int
        }
      }
      path = "/data/student"
      host = "192.168.1.100"
      port = 445
      user = seatunnel
      password = pass
      share = "data"
      file_format_type = "parquet"
    },
    {
      schema {
        table = "teacher"
        fields {
          name = string
          age = int
        }
      }
      path = "/data/teacher"
      host = "192.168.1.100"
      port = 445
      user = seatunnel
      password = pass
      share = "data"
      file_format_type = "parquet"
    }
  ]
}
```

## Changelog

<ChangeLog />
