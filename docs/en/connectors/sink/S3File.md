import ChangeLog from '../changelog/connector-file-s3.md';

# S3File

> S3 File Sink Connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [multimodal](../../introduction/concepts/connector-v2-features.md#multimodal)

  Use binary file format to read and write files in any format, such as videos, pictures, etc. In short, any files can be synchronized to the target place.

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)

  By default, we use 2PC commit to ensure `exactly-once`

- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)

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
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Description

Output data to aws s3 file system.

## Supported DataSource Info

| Datasource | Supported Versions |
|------------|--------------------|
| S3         | current            |

## Database Dependency

> If you use spark/flink, In order to use this connector, You must ensure your spark/flink cluster already integrated hadoop. The tested hadoop version is 2.x.
>
> If you use SeaTunnel Engine, It automatically integrated the hadoop jar when you download and install SeaTunnel Engine. You can check the jar package under `${SEATUNNEL_HOME}/lib` to confirm this.
> To use this connector you need put `hadoop-aws-3.1.4.jar` and `aws-java-sdk-bundle-1.12.692.jar` in `${SEATUNNEL_HOME}/lib` dir.

## Data Type Mapping

If write to `csv`, `text` file type, All column will be string.

### Orc File Type

| SeaTunnel Data type  | Orc Data type         |
|----------------------|-----------------------|
| STRING               | STRING                |
| BOOLEAN              | BOOLEAN               |
| TINYINT              | BYTE                  |
| SMALLINT             | SHORT                 |
| INT                  | INT                   |
| BIGINT               | LONG                  |
| FLOAT                | FLOAT                 |
| FLOAT                | FLOAT                 |
| DOUBLE               | DOUBLE                |
| DECIMAL              | DECIMAL               |
| BYTES                | BINARY                |
| DATE                 | DATE                  |
| TIME <br/> TIMESTAMP | TIMESTAMP             |
| ROW                  | STRUCT                |
| NULL                 | UNSUPPORTED DATA TYPE |
| ARRAY                | LIST                  |
| Map                  | Map                   |

### Parquet File Type

| SeaTunnel Data type  | Parquet Data type     |
|----------------------|-----------------------|
| STRING               | STRING                |
| BOOLEAN              | BOOLEAN               |
| TINYINT              | INT_8                 |
| SMALLINT             | INT_16                |
| INT                  | INT32                 |
| BIGINT               | INT64                 |
| FLOAT                | FLOAT                 |
| FLOAT                | FLOAT                 |
| DOUBLE               | DOUBLE                |
| DECIMAL              | DECIMAL               |
| BYTES                | BINARY                |
| DATE                 | DATE                  |
| TIME <br/> TIMESTAMP | TIMESTAMP_MILLIS      |
| ROW                  | GroupType             |
| NULL                 | UNSUPPORTED DATA TYPE |
| ARRAY                | LIST                  |
| Map                  | Map                   |

## Sink Options

| name                                  | type    | required | default value                                         | Description                                                                                                                                                                     |
|---------------------------------------|---------|----------|-------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| path                                  | string  | yes      | -                                                     |                                                                                                                                                                                 |
| tmp_path                              | string  | no       | /tmp/seatunnel                                        | The result file will write to a tmp path first and then use `mv` to submit tmp dir to target dir. Need a S3 dir.                                                                |
| bucket                                | string  | yes      | -                                                     |                                                                                                                                                                                 |
| fs.s3a.endpoint                       | string  | yes      | -                                                     |                                                                                                                                                                                 |
| fs.s3a.aws.credentials.provider       | string  | yes      | com.amazonaws.auth.InstanceProfileCredentialsProvider | The fully-qualified class name of the S3A credentials provider passed through to Hadoop. Besides the two well-known values `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` (static `access_key`/`secret_key`) and `com.amazonaws.auth.InstanceProfileCredentialsProvider` (default), any S3A credentials provider class available on the classpath is accepted, for example container-based providers such as `com.amazonaws.auth.ContainerCredentialsProvider` or a custom provider. The class must implement `com.amazonaws.auth.AWSCredentialsProvider` and expose one of Hadoop 3.1.4's supported creation mechanisms: a public `(java.net.URI, org.apache.hadoop.conf.Configuration)` constructor, a public `(org.apache.hadoop.conf.Configuration)` constructor, a public static no-arg `getInstance()` factory method returning `AWSCredentialsProvider`, or a public no-arg constructor. Hadoop-style comma- or newline-separated provider chains are accepted and each class is validated independently. The provider jar must be present on the runtime classpath of **every** cluster node (for example under `${SEATUNNEL_HOME}/lib`), not just the submitting node. Note for operators of shared/multi-tenant clusters: this option lets job authors load classes by name, so restrict who can submit jobs accordingly. |
| access_key                            | string  | conditional | -                                                  | Required when `fs.s3a.aws.credentials.provider` is `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`; only used by that provider                                                                          |
| secret_key                            | string  | conditional | -                                                  | Required when `fs.s3a.aws.credentials.provider` is `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`; only used by that provider                                                                          |
| custom_filename                       | boolean | no       | false                                                 | Whether you need custom the filename                                                                                                                                            |
| file_name_expression                  | string  | no       | "${transactionId}"                                    | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format)                                                                                                                                          |
| filename_time_format                  | string  | no       | "yyyy.MM.dd"                                          | Used to build generated file names whenever set; `custom_filename = true` additionally enables the filename option rules (and source-file renaming for binary format)                                                                                                                                          |
| file_format_type                      | string  | no       | "csv"                                                 |                                                                                                                                                                                 |
| filename_extension                    | string  | no       | -                                                     | Override the default file name extensions with custom file name extensions. E.g. `.xml`, `.json`, `dat`, `.customtype`                                                          |
| field_delimiter                       | string  | no       | '\001' for text and ',' for csv            | Only used when file_format is text and csv                                                                                                                                      |
| row_delimiter                         | string  | no       | "\n"                                                  | Only used when file_format is `text`, `csv` and `json`                                                                                                                          |
| have_partition                        | boolean | no       | false                                                 | Whether you need processing partitions.                                                                                                                                         |
| partition_by                          | array   | no       | -                                                     | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating                                                                                                                                           |
| partition_dir_expression              | string  | no       | "${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/"            | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating                                                                                                                                           |
| is_partition_field_write_in_file      | boolean | no       | false                                                 | Partitioning is activated by configuring `partition_by` (non-empty); `have_partition` is not read at runtime and only participates in option-rule gating                                                                                                                                           |
| sink_columns                          | array   | no       |                                                       | When this parameter is empty, all fields are sink columns                                                                                                                       |
| is_enable_transaction                 | boolean | no       | true                                                  |                                                                                                                                                                                 |
| batch_size                            | int     | no       | 1000000                                               |                                                                                                                                                                                 |
| compress_codec                        | string  | no       | none                                                  |                                                                                                                                                                                 |
| multi_table_sink_replica              | int     | no       | 1                                                     | The replica number of sink writers used for each table in a multi-table sink job.                                                                                               |
| common-options                        | object  | no       | -                                                     |                                                                                                                                                                                 |
| max_rows_in_memory                    | int     | no       | -                                                     | Only used when file_format is excel.                                                                                                                                            |
| sheet_max_rows                        | int     | no       | 1048576                                               | Only used when file_format is excel.                                                                                                                                            |
| sheet_name                            | string  | no       | Sheet0                                 | Only used when file_format is excel.                                                                                                                                            |
| csv_string_quote_mode                 | enum    | no       | MINIMAL                                               | Only used when file_format is csv.                                                                                                                                              |
| xml_root_tag                          | string  | no       | RECORDS                                               | Only used when file_format is xml, specifies the tag name of the root element within the XML file.                                                                              |
| xml_row_tag                           | string  | no       | RECORD                                                | Only used when file_format is xml, specifies the tag name of the data rows within the XML file                                                                                  |
| xml_use_attr_format                   | boolean | conditional | -                                                  | Required when writing `xml` files. Specifies whether to process data using the tag attribute format.                                                            |
| single_file_mode                      | boolean | no       | false                                                 | Each parallelism will only output one file. When this parameter is turned on, batch_size will not take effect. The output file name does not have a file block suffix.          |
| create_empty_file_when_no_data        | boolean | no       | false                                                 | When there is no data synchronization upstream, the corresponding data files are still generated.                                                                               |
| parquet_avro_write_timestamp_as_int96 | boolean | no       | false                                                 | Only used when file_format is parquet.                                                                                                                                          |
| parquet_avro_write_fixed_as_int96     | array   | no       | -                                                     | Only used when file_format is parquet.                                                                                                                                          |
| hadoop_s3_properties                  | map     | no       |                                                       | If you need to add a other option, you could add it here and refer to this [link](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)                 |
| schema_evolution_enabled              | boolean | no       | false                                                 | Enable schema evolution support for CDC pipelines. When true, ADD/DROP/RENAME/MODIFY column events from the source are applied to the sink without a job restart. Not supported for binary format. |
| schema_save_mode                      | Enum    | no       | CREATE_SCHEMA_WHEN_NOT_EXIST                          | Before turning on the synchronous task, do different treatment of the target path                                                                                               |
| data_save_mode                        | Enum    | no       | APPEND_DATA                                           | Before opening the synchronous task, the data file in the target path is differently processed                                                                                  |
| enable_header_write                   | boolean | no       | false                                                 | Only used when file_format_type is text,csv.<br/> false:don't write header,true:write header.                                                                                   |
| encoding                              | string  | no       | "UTF-8"                                               | Only used when file_format_type is json,text,csv,xml.                                                                                                                           |
| merge_update_event                    | boolean | no       | false                                                 | Only used when file_format_type is canal_json,debezium_json or maxwell_json. When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data |
| date_format                           | enum | no       | YYYY_MM_DD | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Date type format, used to tell connector how to write date values. Supported formats (examples): YYYY_MM_DD / YYYY_M_D / YYYY_MM_DD_SPOT / YYYY_MM_DD_SLASH (pattern examples: `yyyy-MM-dd`, `yyyy/M/d`, `yyyy.MM.dd`, `yyyy/MM/dd`)|
| datetime_format                       | enum | no       | YYYY_MM_DD_HH_MM_SS | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Datetime type format, used to tell connector how to write datetime values. Supported formats (examples): YYYY_MM_DD_HH_MM_SS / YYYY_MM_DD_HH_MM_SS_SSSSSS / YYYY_MM_DD_HH_MM_SS_SPOT / YYYY_MM_DD_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SLASH / YYYY_M_D_HH_MM_ISO8601 / YYYY_M_D_HH_MM_SS_SLASH / YYYY_M_D_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_NO_SPLIT / YYYY_MM_DD_HH_MM_SS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSS_ISO8601 / YYYY_MM_DD_HH_MM_SS_SSSSSSSSS_ISO8601 (pattern examples: `yyyy-MM-dd HH:mm:ss`, `yyyy.MM.dd HH:mm:ss`, `yyyy/MM/dd HH:mm:ss`, `yyyyMMddHHmmss`, ...)|
| time_format                           | enum | no       | HH_MM_SS | Only used when file_format_type is `text`, `csv`, `excel` or `xml`. Time type format, used to tell connector how to write time values. Supported formats (examples): HH_MM_SS / HH_MM_SS_SSS (pattern examples: `HH:mm:ss`, `HH:mm:ss.SSS`)|

### path [string]

Store the path of the data file to support variable replacement. For example: path=/test/${database_name}/${schema_name}/${table_name}

### hadoop_s3_properties [map]

If you need to add a other option, you could add it here and refer to this [link](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)

```
hadoop_s3_properties {
      "fs.s3a.buffer.dir" = "/data/st_test/s3a"
      "fs.s3a.fast.upload.buffer" = "disk"
   }
```

### custom_filename [boolean]

Whether custom the filename

### file_name_expression [string]

Only used when `custom_filename` is `true`

`file_name_expression` describes the file expression which will be created into the `path`. We can add the variable `${now}` or `${uuid}` in the `file_name_expression`, like `test_${uuid}_${now}`,
`${now}` represents the current time, and its format can be defined by specifying the option `filename_time_format`.

Please note that, when `is_enable_transaction` is `true`, `file_name_expression` must contain `${transactionId}` (the default `file_name_expression` is `"${transactionId}"`); when it is `false`, a custom `file_name_expression` without `${transactionId}` is accepted. Setting it to `false` does not disable staging and committing on checkpoint.

### filename_time_format [string]

Only used when `custom_filename` is `true`

When the format in the `file_name_expression` parameter is `xxxx-${now}` , `filename_time_format` can specify the time format of the path, and the default value is `yyyy.MM.dd` . The commonly used time formats are listed as follows:

| Symbol |    Description     |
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

Tips: excel type does not support any compression format

### common options

Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.

### max_rows_in_memory [int]

When File Format is Excel,The maximum number of data items that can be cached in the memory.

### sheet_max_rows [int]

When file format is Excel, the maximum number of rows per sheet.

### sheet_name [string]

Writer the sheet of the workbook

### csv_string_quote_mode [enum]

When File Format is CSV,The string quote mode of CSV.

ARRAY, MAP and ROW columns are quoted in the `ALL` and `MINIMAL` modes when their value contains the field delimiter, a quote or a line break.

- ALL: All String fields will be quoted.
- MINIMAL: Quotes fields which contain special characters such as a the field delimiter, quote character or any of the characters in the line separator string.
- NONE: Never quotes fields. When the delimiter occurs in data, the printer prefixes it with the escape character. If the escape character is not set, format validation throws an exception.

### xml_root_tag [string]

Specifies the tag name of the root element within the XML file.

### xml_row_tag [string]

Specifies the tag name of the data rows within the XML file.

### xml_use_attr_format [boolean]

Required when writing `xml` files. Specifies whether to process data using the tag attribute format.

### parquet_avro_write_timestamp_as_int96 [boolean]

Support writing Parquet INT96 from a timestamp, only valid for parquet files.

### parquet_avro_write_fixed_as_int96 [array]

Support writing Parquet INT96 from a 12-byte field, only valid for parquet files.

### schema_save_mode [Enum]

Before turning on the synchronous task, do different treatment of the target path.  
Option introduction：  
`RECREATE_SCHEMA` ：Will be created when the path does not exist. If the path already exists, delete the path and recreate it.         
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：Will Created when the path does not exist, use the path when the path is existed.        
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：Error will be reported when the path does not exist  
`IGNORE` ：Ignore the treatment of the table

### data_save_mode [Enum]

Before opening the synchronous task, the data file in the target path is differently processed.
Option introduction：  
`DROP_DATA`： use the path but delete data files in the path.
`APPEND_DATA`：use the path, and add new files in the path for write data.   
`ERROR_WHEN_DATA_EXISTS`：When there are some data files in the path, an error will is reported.

### encoding [string]

Only used when file_format_type is json,text,csv,xml.
The encoding of the file to write. This param will be parsed by `Charset.forName(encoding)`.

### merge_update_event [boolean]

Only used when file_format_type is canal_json,debezium_json or maxwell_json. 
When value is true, the UPDATE_AFTER and UPDATE_BEFORE event will be merged into UPDATE event data

## Example

### Simple

> This example defines a SeaTunnel synchronization task that automatically generates data through FakeSource and sends it to S3File Sink. FakeSource generates a total of 16 rows of data (row.num=16), with each row having two fields, name (string type) and age (int type). The final target s3 dir will also create a file and all of the data in write in it.
> Before run this job, you need create s3 path: /seatunnel/text. And if you have not yet installed and deployed SeaTunnel, you need to follow the instructions in [Install SeaTunnel](../../getting-started/locally/deployment.md) to install and deploy SeaTunnel. And then follow the instructions in [Quick Start With SeaTunnel Engine](../../getting-started/locally/quick-start-seatunnel-engine.md) to run this job.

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
        c_map = "map<string, array<int>>"
        c_array = "array<int>"
        name = string
        c_boolean = boolean
        age = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(16, 1)"
        c_null = "null"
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
    S3File {
      bucket = "s3a://seatunnel-test"
      tmp_path = "/tmp/seatunnel"
      path="/seatunnel/text"
      fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
      fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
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
      is_enable_transaction=true
      hadoop_s3_properties {
        "fs.s3a.buffer.dir" = "/data/st_test/s3a"
        "fs.s3a.fast.upload.buffer" = "disk"
      }
  }
  # If you would like to get more information about how to configure seatunnel and see full list of sink plugins,
  # please go to https://seatunnel.apache.org/docs/connectors/sink
}
```

For text file format with `have_partition` and `custom_filename` and `sink_columns`
and `com.amazonaws.auth.InstanceProfileCredentialsProvider`

```hocon

  S3File {
    bucket = "s3a://seatunnel-test"
    tmp_path = "/tmp/seatunnel"
    path="/seatunnel/text"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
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
    is_enable_transaction=true
    hadoop_s3_properties {
      "fs.s3a.buffer.dir" = "/data/st_test/s3a"
      "fs.s3a.fast.upload.buffer" = "disk"
    }
  }

```

For parquet file format simple config with `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`

```hocon

  S3File {
    bucket = "s3a://seatunnel-test"
    tmp_path = "/tmp/seatunnel"
    path="/seatunnel/parquet"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "parquet"
    hadoop_s3_properties {
      "fs.s3a.buffer.dir" = "/data/st_test/s3a"
      "fs.s3a.fast.upload.buffer" = "disk"
    }
  }

```

For orc file format simple config with `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`

```hocon

  S3File {
    bucket = "s3a://seatunnel-test"
    tmp_path = "/tmp/seatunnel"
    path="/seatunnel/orc"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "orc"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode="APPEND_DATA"
  }

```

Multi-table writing and saveMode

```hocon
env {
  "job.name"="SeaTunnel_job"
  "job.mode"=STREAMING
}
source {
  MySQL-CDC {
      database-names=[
          "wls_t1"
      ]
      table-names=[
          "wls_t1.mysqlcdc_to_s3_t3",
          "wls_t1.mysqlcdc_to_s3_t4",
          "wls_t1.mysqlcdc_to_s3_t5",
          "wls_t1.mysqlcdc_to_s3_t1",
          "wls_t1.mysqlcdc_to_s3_t2"
      ]
      password="xxxxxx"
      username="xxxxxxxxxxxxx"
      url="jdbc:mysql://localhost:3306/qa_source"
  }
}

transform {
}

sink {
  S3File {
    bucket = "s3a://seatunnel-test"
    tmp_path = "/tmp/seatunnel/${table_name}"
    path="/test/${table_name}"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "orc"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode="APPEND_DATA"
  }
}
```

### enable_header_write [boolean]

Only used when file_format_type is text,csv.false:don't write header,true:write header.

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
S3File {
    path = "/test/cdc/${table_name}"
    bucket = "s3a://seatunnel-test"
    fs.s3a.endpoint = "s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    file_format_type = "parquet"
    schema_evolution_enabled = true
}
```

For production jobs, avoid hardcoding long-lived keys in job files. Prefer an IAM-based provider such as `fs.s3a.aws.credentials.provider = com.amazonaws.auth.InstanceProfileCredentialsProvider`, or inject `access_key` and `secret_key` with SeaTunnel variable substitution.

### Writing with STS AssumeRole (cross-account writes)

For sinks that must write to a bucket owned by a different AWS account, assume an IAM role and pass the temporary session credentials through `hadoop_s3_properties`. The temporary credentials are issued by `sts:AssumeRole` and used via `TemporaryAWSCredentialsProvider`.

```hocon
sink {
  S3File {
    path = "/cross-account/prefix"
    bucket = "s3a://target-bucket"
    fs.s3a.endpoint = "s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
    hadoop_s3_properties = {
      "fs.s3a.access.key"    = "<assumed-role-access-key>"
      "fs.s3a.secret.key"    = "<assumed-role-secret-key>"
      "fs.s3a.session.token" = "<assumed-role-session-token>"
    }
    file_format_type = "parquet"
    schema_evolution_enabled = true
  }
}
```

For AWS SSO/Profile-based roles, swap the provider class (for example `com.amazonaws.auth.profile.ProfileCredentialsProvider` with `fs.s3a.profile` and `fs.s3a.credentialsFile`) and pass the provider-specific keys under `hadoop_s3_properties`. See the [Hadoop AWS](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html) documentation for the full set of supported `fs.s3a.*` keys.

## Credential Provider in Container Environments

When running SeaTunnel in container environments (Kubernetes, ECS, EKS, Docker), the S3File connector accepts any fully-qualified S3A credentials provider class that implements `com.amazonaws.auth.AWSCredentialsProvider` and is available on the classpath. The `fs.s3a.aws.credentials.provider` option is validated at config-parse time when the class is resolvable on the node building the configuration: the class must implement the AWS credentials provider interface and must not be abstract. When the class cannot be resolved (e.g., the provider JAR is only available on worker nodes), validation is deferred to runtime on the worker actually running S3A.

### Supported Credential Providers

| Provider | Class Name | Typical Use |
|----------|------------|-------------|
| Simple AWSCredentials | `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` | Static access key / secret key |
| Instance Profile | `com.amazonaws.auth.InstanceProfileCredentialsProvider` | EC2 instance role (default) |
| Container | `com.amazonaws.auth.ContainerCredentialsProvider` | ECS task role |
| Default Chain | `com.amazonaws.auth.DefaultAWSCredentialsProviderChain` | Multi-source fallback chain |
| Custom | Any `com.amazonaws.auth.AWSCredentialsProvider` implementation | User-defined provider |

### Kubernetes / EKS Configuration

**EC2 Node Instance Role (Recommended)**: If your EKS worker nodes have an EC2 instance profile with S3 permissions, the default `InstanceProfileCredentialsProvider` resolves credentials from the instance metadata service automatically:

```hocon
S3File {
  bucket = "s3a://my-bucket"
  tmp_path = "/tmp/seatunnel"
  fs.s3a.endpoint = "s3.amazonaws.com"
  path = "/data/output"
  file_format_type = "parquet"
}
```

**Static Keys via Kubernetes Secrets (Fallback)**: If instance roles are not available, inject credentials from a Kubernetes Secret:

```hocon
S3File {
  bucket = "s3a://my-bucket"
  tmp_path = "/tmp/seatunnel"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
  access_key = "<from-k8s-secret>"
  secret_key = "<from-k8s-secret>"
  path = "/data/output"
  file_format_type = "parquet"
}
```

**DefaultAWSCredentialsProviderChain**: For flexible deployments, the default chain tries multiple credential sources in order (environment variables → system properties → profile → container → instance profile):

```hocon
S3File {
  bucket = "s3a://my-bucket"
  tmp_path = "/tmp/seatunnel"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
  path = "/data/output"
  file_format_type = "parquet"
}
```

### ECS Task Role

When running on ECS with the `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` environment variable set automatically by the ECS agent:

```hocon
S3File {
  bucket = "s3a://my-bucket"
  tmp_path = "/tmp/seatunnel"
  fs.s3a.endpoint = "s3.amazonaws.com"
  fs.s3a.aws.credentials.provider = "com.amazonaws.auth.ContainerCredentialsProvider"
  path = "/data/output"
  file_format_type = "parquet"
}
```

### EKS IRSA

EKS IAM Roles for Service Accounts (IRSA) requires the `WebIdentityTokenCredentialsProvider` class. This class is available in newer AWS SDK v1.x releases (e.g. 1.11.5xx+) but is **not included** in the older AWS SDK v1.x (1.11.271) bundled with SeaTunnel. The following alternatives are recommended:

1. **Use the EC2 node instance role** — attach an IAM role to the EKS worker node and keep the default `InstanceProfileCredentialsProvider`.
2. **Use `SimpleAWSCredentialsProvider`** with credentials injected from a Kubernetes Secret.
3. **Add a newer AWS SDK JAR** that includes `WebIdentityTokenCredentialsProvider` to `${SEATUNNEL_HOME}/lib` on all cluster nodes.

### Passing Additional Options via `hadoop_s3_properties`

For provider-specific configuration keys (e.g., `fs.s3a.session.token`, `fs.s3a.assumed.role.arn`), use the `hadoop_s3_properties` map:

```hocon
hadoop_s3_properties {
  "fs.s3a.session.token" = "<session-token>"
  "fs.s3a.assumed.role.arn" = "arn:aws:iam::123456789012:role/my-role"
}
```

The connector passes these keys directly to the Hadoop S3A configuration. Note: the connector always overwrites the `fs.s3a.aws.credentials.provider` key with the option value, so you cannot override it via `hadoop_s3_properties`.

### Troubleshooting

**You may see a `Factory initialize failed` (or similar classloading) error**: This typically means the credential provider class is not on the classpath. Ensure the provider JAR is present in `${SEATUNNEL_HOME}/lib` on **every** cluster node (not just the submitting node).

**`No AWS Credentials provided by ...`**: The configured credential provider could not resolve credentials. Check:
- `SimpleAWSCredentialsProvider`: verify `access_key` and `secret_key` are set.
- `InstanceProfileCredentialsProvider`: verify the EC2 instance has an IAM role attached.
- `ContainerCredentialsProvider`: verify the `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` environment variable is set.

**`IllegalArgumentException` at config-parse time**: The class name is malformed or the class does not implement `com.amazonaws.auth.AWSCredentialsProvider`. Verify the fully-qualified class name and that the class implements the required interface.

## Changelog

<ChangeLog />
