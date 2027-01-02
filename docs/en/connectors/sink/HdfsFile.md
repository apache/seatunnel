import ChangeLog from '../changelog/connector-file-hadoop.md';

# HdfsFile

> HDFS File Sink Connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [multimodal](../../introduction/concepts/connector-v2-features.md#multimodal)

  Use binary file format to read and write files in any format, such as videos, pictures, etc. In short, any files can be synchronized to the target place.

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)

By default, we use 2PC commit to ensure `exactly-once`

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
- [x] compress codec
  - [x] `text`/`json`/`csv`: lzo, none
  - [x] `orc`: lzo, none, snappy, lz4, zstd, zlib
  - [x] `parquet`: lzo, none, snappy, lz4, zstd, gzip, brotli
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Description

Output data to hdfs file

## Supported DataSource Info

| Datasource | Supported Versions |
|------------|--------------------|
| HdfsFile   | hadoop 2.x and 3.x |

## Sink Options

| Name                                  | Type    | Required | Default                                    | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
|---------------------------------------|---------|----------|--------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| fs.defaultFS                          | string  | yes      | -                                          | Hadoop cluster address. Supports the following formats:<br/>- Standard HDFS: `hdfs://hadoopcluster` or `hdfs://namenode:9000`<br/>- ViewFS (Federated HDFS): `viewfs://mycluster`<br/>See ViewFS configuration example below.                                                                                                                                                                                                                                                            |
| path                                  | string  | yes      | -                                          | The target dir path is required.                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| tmp_path                              | string  | no       | /tmp/seatunnel                             | The result file will write to a tmp path first and then use `mv` to submit tmp dir to target dir. Need a hdfs path.                                                                                                                                                                                                                                                                                                                                                                      |
| hdfs_site_path                        | string  | no       | -                                          | The path of `hdfs-site.xml`, used to load ha configuration of namenodes                                                                                                                                                                                                                                                                                                                                                                                                                  |
| custom_filename                       | boolean | no       | false                                      | Whether you need custom the filename                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| file_name_expression                  | string  | no       | "${transactionId}"                         | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format).`file_name_expression` describes the file expression which will be created into the `path`. We can add the variable `${now}` or `${uuid}` in the `file_name_expression`, like `test_${uuid}_${now}`,`${now}` represents the current time, and its format can be defined by specifying the option `filename_time_format`.Please note that, when `is_enable_transaction` is `true`, `file_name_expression` must contain `${transactionId}` (the default `file_name_expression` is `"${transactionId}"`); when it is `false`, a custom `file_name_expression` without `${transactionId}` is accepted. Setting it to `false` does not disable staging and committing on checkpoint. |
| filename_time_format                  | string  | no       | "yyyy.MM.dd"                               | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format).When the format in the `file_name_expression` parameter is `xxxx-${now}` , `filename_time_format` can specify the time format of the path, and the default value is `yyyy.MM.dd` . The commonly used time formats are listed as follows:[y:Year,M:Month,d:Day of month,H:Hour in day (0-23),m:Minute in hour,s:Second in minute]                                                                                                              |
| file_format_type                      | string  | no       | "csv"                                      | We supported as the following file types:`text` `csv` `parquet` `orc` `json` `excel` `xml` `binary` `canal_json` `debezium_json` `maxwell_json`.Please note that, The final file name will end with the file_format's suffix, the suffix of the text file is `txt`.                                                                                                                                                                                              |
| filename_extension                    | string  | no       | -                                          | Override the default file name extensions with custom file name extensions. E.g. `.xml`, `.json`, `dat`, `.customtype`                                                                                                                                                                                                                                                                                                                                                                   |
| date_format                           | enum | no       | YYYY_MM_DD | Only used when file_format is `text`, `csv`, `excel` or `xml`. Date type format, used to tell connector how to write date values. Supported formats (examples): YYYY_MM_DD / YYYY_M_D / YYYY_MM_DD_SPOT / YYYY_MM_DD_SLASH (pattern examples: `yyyy-MM-dd`, `yyyy/M/d`, `yyyy.MM.dd`, `yyyy/MM/dd`)|
| datetime_format                       | enum | no       | YYYY_MM_DD_HH_MM_SS | Only used when file_format is `text`, `csv`, `excel` or `xml`. Datetime type format, used to tell connector how to write datetime values. Supported formats (examples): YYYY_MM_DD_HH_MM_SS / YYYY_MM_DD_HH_MM_SS_SSSSSS / YYYY_MM_DD_HH_MM_SS_SPOT / YYYY_MM_DD_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SLASH / YYYY_M_D_HH_MM_ISO8601 / YYYY_M_D_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_NO_SPLIT / YYYY_MM_DD_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSSSSS_ISO8601 (pattern examples: `yyyy-MM-dd HH:mm:ss`, `yyyy.MM.dd HH:mm:ss`, `yyyy/MM/dd HH:mm:ss`, `yyyyMMddHHmmss`, ...)|
| time_format                           | enum | no       | HH_MM_SS | Only used when file_format is `text`, `csv`, `excel` or `xml`. Time type format, used to tell connector how to write time values. Supported formats (examples): HH_MM_SS / HH_MM_SS_SSS (pattern examples: `HH:mm:ss`, `HH:mm:ss.SSS`)|
| field_delimiter                       | string  | no       | '\001' for text and ',' for csv            | Only used when file_format is `text` and `csv`. The separator between columns in a row of data.                                                                                                                                                                                                                                                                                                                                                                                          |
| row_delimiter                         | string  | no       | "\n"                                       | Only used when file_format is `text`, `csv` and `json`. The separator between rows in a file.                                                                                                                                                                                                                                                                                                                                                                                            |
| have_partition                        | boolean | no       | false                                      | Whether you need processing partitions.                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| partition_by                          | array   | no       | -                                          | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating,Partition data based on selected fields.                                                                                                                                                                                                                                                                                                                                                                                                           |
| partition_dir_expression              | string  | no       | "${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/" | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating,If the `partition_by` is specified, we will generate the corresponding partition directory based on the partition information, and the final file will be placed in the partition directory. Default `partition_dir_expression` is `${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/`. `k0` is the first partition field and `v0` is the value of the first partition field.                                                                               |
| is_partition_field_write_in_file      | boolean | no       | false                                      | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating. If `is_partition_field_write_in_file` is `true`, the partition field and the value of it will be write into data file.For example, if you want to write a Hive Data File, Its value should be `false`.                                                                                                                                                                                                                                        |
| sink_columns                          | array   | no       |                                            | When this parameter is empty, all fields are sink columns.Which columns need be write to file, default value is all of the columns get from `Transform` or `Source`. The order of the fields determines the order in which the file is actually written.                                                                                                                                                                                                                                 |
| is_enable_transaction                 | boolean | no       | true                                       | If `is_enable_transaction` is true, we will ensure that data will not be lost or duplicated when it is written to the target directory.Please note that, when `is_enable_transaction` is `true`, `file_name_expression` must contain `${transactionId}` (the default `file_name_expression` is `"${transactionId}"`); when it is `false`, a custom `file_name_expression` without `${transactionId}` is accepted. Setting it to `false` does not disable staging and committing on checkpoint.Both `true` and `false` are accepted; `false` only relaxes the requirement that `file_name_expression` contains `${transactionId}`.                                                                                                                                                                                                     |
| batch_size                            | int     | no       | 1000000                                    | The maximum number of rows in a file. For SeaTunnel Engine, the number of lines in the file is determined by `batch_size` and `checkpoint.interval` jointly decide. If the value of `checkpoint.interval` is large enough, sink writer will write rows in a file until the rows in the file larger than `batch_size`. If `checkpoint.interval` is small, the sink writer will create a new file when a new checkpoint trigger.                                                           |
| compress_codec                        | string  | no       | none                                       | The compress codec of files and the details that supported as the following shown:[txt: `lzo` `none`,json: `lzo` `none`,csv: `lzo` `none`,orc: `lzo` `snappy` `lz4` `zlib` `zstd` `none`,parquet: `lzo` `snappy` `lz4` `gzip` `brotli` `zstd` `none`].Tips: excel type does not support any compression format.                                                                                                                                                                                 |
| krb5_path                             | string  | no       | /etc/krb5.conf                             | The krb5 path of kerberos                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| kerberos_principal                    | string  | no       | -                                          | The principal of kerberos                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| kerberos_keytab_path                  | string  | no       | -                                          | The keytab path of kerberos                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| common-options                        | object  | no       | -                                          | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details                                                                                                                                                                                                                                                                                                                                                                              |
| max_rows_in_memory                    | int     | no       | -                                          | Only used when file_format is excel.When File Format is Excel,The maximum number of data items that can be cached in the memory.                                                                                                                                                                                                                                                                                                                                                         |
| sheet_max_rows                        | int     | no       | 1048576                                    | Only used when file_format is excel.                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| sheet_name                            | string  | no       | Sheet0                      | Only used when file_format is excel.Writer the sheet of the workbook                                                                                                                                                                                                                                                                                                                                                                                                                     |
| csv_string_quote_mode                 | enum    | no       | MINIMAL                                    | Only used when file_format is csv.                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| xml_root_tag                          | string  | no       | RECORDS                                    | Only used when file_format is xml, specifies the tag name of the root element within the XML file.                                                                                                                                                                                                                                                                                                                                                                                       |
| xml_row_tag                           | string  | no       | RECORD                                     | Only used when file_format is xml, specifies the tag name of the data rows within the XML file                                                                                                                                                                                                                                                                                                                                                                                           |
| xml_use_attr_format | boolean | conditional | - | Only used when file_format is xml, specifies Whether to process data using the tag attribute format. Required when writing `xml` files. |
| single_file_mode                      | boolean | no       | false                                      | Each parallelism will only output one file. When this parameter is turned on, batch_size will not take effect. The output file name does not have a file block suffix.                                                                                                                                                                                                                                                                                                                   |
| create_empty_file_when_no_data        | boolean | no       | false                                      | When there is no data synchronization upstream, the corresponding data files are still generated.                                                                                                                                                                                                                                                                                                                                                                                        |
| parquet_avro_write_timestamp_as_int96 | boolean | no       | false                                      | Only used when file_format is parquet.                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| parquet_avro_write_fixed_as_int96     | array   | no       | -                                          | Only used when file_format is parquet.                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| enable_header_write                   | boolean | no       | false                                      | Only used when file_format_type is text,csv.<br/> false:don't write header,true:write header.                                                                                                                                                                                                                                                                                                                                                                                            |
| encoding                              | string  | no       | "UTF-8"                                    | Only used when file_format_type is json,text,csv,xml.                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| remote_user                           | string  | no       | -                                          | The remote user name of hdfs.                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| schema_evolution_enabled              | boolean | no       | false                                      | Enable schema evolution support for CDC pipelines. When true, ADD/DROP/RENAME/MODIFY column events from the source are applied to the sink without a job restart. Not supported for binary format.                                                                                                                                                                                                                                                                                       |
| schema_save_mode                      | string  | no       | CREATE_SCHEMA_WHEN_NOT_EXIST               | Existing dir processing method                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| data_save_mode                        | string  | no       | APPEND_DATA                                | Existing data processing method                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| multi_table_sink_replica              | int     | no       | 1                                          | The replica number of sink writers used for each table in a multi-table sink job.                                                                                                                                                                                                                                                                                                                                                                                                         |
| merge_update_event                    | boolean | no       | false                                      | Only used when file_format_type is canal_json,debezium_json or maxwell_json. When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data                                                                                                                                                                                                                                                                                                          |

### Tips

> If you use spark/flink, In order to use this connector, You must ensure your spark/flink cluster already integrated hadoop. The tested hadoop version is 2.x. If you use SeaTunnel Engine, It automatically integrated the hadoop jar when you download and install SeaTunnel Engine. You can check the jar package under ${SEATUNNEL_HOME}/lib to confirm this.

### schema_save_mode [string]

Existing dir processing method.
- RECREATE_SCHEMA: will create when the dir does not exist, delete and recreate when the dir is exist
- CREATE_SCHEMA_WHEN_NOT_EXIST: will create when the dir does not exist, skipped when the dir is exist
- ERROR_WHEN_SCHEMA_NOT_EXIST: error will be reported when the dir does not exist
- IGNORE ：Ignore the treatment of the table

### data_save_mode [string]

Existing data processing method.
- DROP_DATA: preserve dir and delete data files
- APPEND_DATA: preserve dir, preserve data files
- ERROR_WHEN_DATA_EXISTS: when there is data files, an error is reported

### schema_evolution_enabled [boolean]

When set to `true`, the file sink handles CDC schema change events (ADD COLUMN, DROP COLUMN, RENAME COLUMN, MODIFY COLUMN type) at runtime without requiring a job restart. On each schema change the current output file is closed and a new file is opened with the updated schema.

**Supported formats:** All file formats except `binary`. Enabling this option with `file_format_type = binary` will fail at job startup with a config validation error.

**Partition constraint:** When `have_partition = true`, dropping a column listed in `partition_by` is not allowed and will fail fast. Partition columns must remain stable across schema changes.

**When `schema_evolution_enabled = false` (default):** If the upstream CDC source has `schema-changes.enabled = true` and an `AlterTableEvent` arrives at the sink, the job will throw immediately with an actionable error:
> `Received AlterTableEvent but schema_evolution_enabled=false at this sink. Either set schema_evolution_enabled=true to handle schema changes, or set schema-changes.enabled=false at the CDC source to suppress them.`

Users on the default CDC source config (`schema-changes.enabled = false`) are completely unaffected.

**Known limitation:** Schema changes are not atomic with checkpointing. If the job crashes in the narrow window between file rotation and schema metadata update, rows written after restore may use the pre-change schema. This is a known architectural gap shared across other SeaTunnel sinks. For full restart-with-DDL correctness, a follow-up CDC source fix is required (tracked separately).

Example usage in a CDC pipeline:

```hocon
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/seatunnel/cdc/${table_name}"
    file_format_type = "parquet"
    schema_evolution_enabled = true
}
```

### multi_table_sink_replica [int]

The replica number of sink writers used for each table in a multi-table sink job. The default value is `1`; increase it only when each table needs more sink writer parallelism.

### merge_update_event [boolean]

Only used when file_format_type is canal_json,debezium_json or maxwell_json. 
When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data

### ORC ZSTD compatibility

ORC supports `compress_codec = "zstd"`. The shared file connector ORC dependency is upgraded from 1.5.6 to 1.8.7. ZSTD output is genuinely compressed, and downstream readers must support ORC ZSTD; keeping ORC file version 0.12 does not make older readers compatible. Verify or upgrade downstream readers before enabling ZSTD, or retain a mutually supported codec such as `snappy` or `zlib`. The default remains `none`.

## Task Example

### Simple

> This example defines a SeaTunnel synchronization task that automatically generates data through FakeSource and sends it to Hdfs.

```
# Defining the runtime environment
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  FakeSource {
    parallelism = 1
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        c_map = "map<string, smallint>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(30, 8)"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
  }
  # If you would like to get more information about how to configure seatunnel and see full list of source plugins,
  # please go to https://seatunnel.apache.org/docs/connectors/source
}

transform {
  # If you would like to get more information about how to configure seatunnel and see full list of transform plugins,
    # please go to https://seatunnel.apache.org/docs/transforms
}

sink {
    HdfsFile {
      fs.defaultFS = "hdfs://hadoopcluster"
      path = "/tmp/hive/warehouse/test2"
      file_format_type = "orc"
    }
  # If you would like to get more information about how to configure seatunnel and see full list of sink plugins,
  # please go to https://seatunnel.apache.org/docs/connectors/sink
}
```

### For orc file format simple config

```
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/hive/warehouse/test2"
    file_format_type = "orc"
}
```

### For text file format with `have_partition` and `custom_filename` and `sink_columns`

```
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/hive/warehouse/test2"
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
```

### For parquet file format with `have_partition` and `custom_filename` and `sink_columns`

```
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/hive/warehouse/test2"
    have_partition = true
    partition_by = ["age"]
    partition_dir_expression = "${k0}=${v0}"
    is_partition_field_write_in_file = true
    custom_filename = true
    file_name_expression = "${transactionId}_${now}"
    filename_time_format = "yyyy.MM.dd"
    file_format_type = "parquet"
    sink_columns = ["name","age"]
    is_enable_transaction = true
}
```

### For kerberos simple config

```
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/hive/warehouse/test2"
    hdfs_site_path = "/path/to/your/hdfs_site_path"
    kerberos_principal = "your_principal@EXAMPLE.COM"
    kerberos_keytab_path = "/path/to/your/keytab/file.keytab"
}
```
### enable_header_write [boolean]

Only used when file_format_type is text,csv.false:don't write header,true:write header.

### csv_string_quote_mode [enum]

When File Format is CSV,The string quote mode of CSV.

ARRAY, MAP and ROW columns are quoted in the `ALL` and `MINIMAL` modes when their value contains the field delimiter, a quote or a line break.

- ALL: All String fields will be quoted.
- MINIMAL: Quotes fields which contain special characters such as a the field delimiter, quote character or any of the characters in the line separator string.
- NONE: Never quotes fields. When the delimiter occurs in data, the printer prefixes it with the escape character. If the escape character is not set, format validation throws an exception.

### For compress simple config

```
HdfsFile {
    fs.defaultFS = "hdfs://hadoopcluster"
    path = "/tmp/hive/warehouse/test2"
    compress_codec = "lzo"
}
```

### ViewFS (Federated HDFS) Configuration Example

ViewFS allows you to unify multiple HDFS clusters or namespaces into a single logical namespace. This is very useful for HDFS Federation scenarios.

```hocon
HdfsFile {
    fs.defaultFS = "viewfs://mycluster"
    path = "/data/output"
    file_format_type = "parquet"
    hdfs_site_path = "/path/to/core-site.xml"
    data_save_mode = "DROP_DATA"
}
```

Configure mount table in `core-site.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <property>
        <name>fs.viewfs.mounttable.mycluster.link./data</name>
        <value>hdfs://namenode1:9000/data</value>
    </property>
    <property>
        <name>fs.viewfs.mounttable.mycluster.link./logs</name>
        <value>hdfs://namenode2:9000/logs</value>
    </property>
    <property>
        <name>fs.viewfs.mounttable.mycluster.link./tmp</name>
        <value>hdfs://namenode3:9000/tmp</value>
    </property>
</configuration>
```

### Writing to an HA HDFS Cluster (Kerberos-enabled)

When writing to an HA HDFS cluster that uses Kerberos, supply the Kerberos principal/keytab in addition to the nameservice URI. The connector picks up the same authentication the rest of your Hadoop tooling uses, so the principal's HDFS permissions must allow writes to the target directory.

```hocon
sink {
  HdfsFile {
    fs.defaultFS = "hdfs://mycluster"
    path = "/data/landing/events"
    file_format_type = "parquet"
    hdfs_site_path = "/etc/hadoop/conf/hdfs-site.xml"
    kerberos_principal = "sink@EXAMPLE.COM"
    kerberos_keytab_path = "/etc/security/keytabs/sink.keytab"
    krb5_path = "/etc/krb5.conf"
  }
}
```

`kerberos_principal` and `kerberos_keytab_path` must be configured together: if only one of them is set, the connector fails with `Please set kerberosKeytabPath` / `Please set kerberosPrincipal`. When both are set, the connector sets `java.security.krb5.conf` from `krb5_path` (default `/etc/krb5.conf`), performs a Kerberos login from the keytab via `UserGroupInformation.loginUserFromKeytabAndReturnUGI`, and automatically refreshes the TGT on each file-system operation. The keytab file must exist on every worker node, and the principal's HDFS permissions must allow writes to the target directory. For cluster-level auth issues, check the worker logs for `LoginException` / `KrbException` messages — those indicate a credential problem, not a connector bug.

## Changelog

<ChangeLog />
