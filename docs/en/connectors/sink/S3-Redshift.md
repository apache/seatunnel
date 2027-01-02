import ChangeLog from '../changelog/connector-s3-redshift.md';

# S3Redshift

> The way of S3Redshift is to write data into S3, and then use Redshift's COPY command to import data from S3 to Redshift.

## Description

Output data to AWS Redshift.

> Tips:
> We based on the [S3File](S3File.md) to implement this connector. So you can use the same configuration as S3File.
> We made some trade-offs in order to support more file types, so we used the HDFS protocol for internal access to S3 and this connector need some hadoop dependencies.
> It's only support hadoop version **2.6.5+**.

## Key features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)

By default, we use 2PC commit to ensure `exactly-once`

- [x] file format type
  - [x] text
  - [x] csv
  - [x] parquet
  - [x] orc
  - [x] json
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Options

|               name               |  type   | required |                       default value                       |                                                                                                       Description                                                                                                        |
|----------------------------------|---------|----------|-----------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| jdbc_url                         | string  | yes      | -                                                         | The JDBC URL to connect to the Redshift database, for example `jdbc:redshift://your-cluster.region.redshift.amazonaws.com:5439/your_database`.                                                                              |
| jdbc_user                        | string  | yes      | -                                                         | The JDBC user to connect to the Redshift database.                                                                                                                                                                       |
| jdbc_password                    | string  | yes      | -                                                         | The JDBC password to connect to the Redshift database.                                                                                                                                                                  |
| execute_sql                      | string  | yes      | -                                                         | The SQL to execute after the data is written to S3. This is typically a Redshift `COPY` command (see `### execute_sql` below for the placeholders it must contain).                                                       |
| path                             | string  | yes      | -                                                         | The target directory path under the bucket. The connector appends the actual file path to your `execute_sql` via the `${path}` placeholder.                                                                              |
| bucket                           | string  | yes      | -                                                         | The bucket address of the S3 file system, for example `s3a://seatunnel-test`. Use the `s3a` protocol for Hadoop-backed reads.                                                                                            |
| access_key                       | string  | no       | -                                                         | The access key of the S3 file system. If not set, the Hadoop credential provider chain must be configured correctly. See [hadoop-aws](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html). |
| fs.s3a.endpoint                  | string  | yes      | -                                                         | The endpoint of the S3 file system, for example `https://s3.amazonaws.com`.                                                                                                                                             |
| fs.s3a.aws.credentials.provider  | string  | yes      | com.amazonaws.auth.InstanceProfileCredentialsProvider     | The implementation class of the S3A credentials provider. When set to `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`, `access_key` and `secret_key` are required.                                              |
| secret_key                       | string  | no       | -                                                         | The secret key of the S3 file system. Required when `fs.s3a.aws.credentials.provider` is `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`. See [hadoop-aws](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html).  |
| hadoop_s3_properties             | map     | no       | -                                                         | Additional Hadoop S3A/Hadoop-AWS options. `fs.s3a.aws.credentials.provider` and `fs.s3a.endpoint` are read from the top level and overwrite any value set here, so set them as top-level options. See [Hadoop-AWS](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html). |
| file_name_expression             | string  | no       | "${transactionId}"                                        | File name expression appended under `path`. Use `${now}` or `${uuid}` to inject timestamp or UUID. When `is_enable_transaction = true`, `${transactionId}_` is automatically prepended.                                  |
| file_format_type                 | string  | no       | csv                                                       | File format written to S3. Supported values: `text`, `csv`, `parquet`, `orc`, `json`. The final file name ends with the corresponding suffix (e.g. `txt` for text).                                                       |
| filename_time_format             | string  | no       | "yyyy.MM.dd"                                              | Time format used to resolve `${now}` inside `file_name_expression`. See [Java SimpleDateFormat](https://docs.oracle.com/javase/tutorial/i18n/format/simpleDateFormat.html) for the full syntax.                          |
| field_delimiter                  | string  | no       | '\001'                                                    | Column delimiter used in `text` and `csv` files.                                                                                                                                                                          |
| row_delimiter                    | string  | no       | "\n"                                                      | Row delimiter used in `text` and `csv` files.                                                                                                                                                                             |
| partition_by                     | array   | no       | -                                                         | Partition the data by the listed upstream fields. Partition directories are derived from `partition_dir_expression`.                                                                                                       |
| partition_dir_expression         | string  | no       | "${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/"                | Expression used to derive the partition directory layout from `partition_by` fields.                                                                                                                                      |
| is_partition_field_write_in_file | boolean | no       | false                                                     | When `true`, the partition field and its value are written into the data file in addition to the partition directory. Set to `false` for Hive-style data files.                                                            |
| sink_columns                     | array   | no       | All fields are sink columns when empty                    | Columns to write to the file. The order of the fields determines the order in which the file is actually written.                                                                                                          |
| is_enable_transaction            | boolean | no       | true                                                      | When `true`, the connector guarantees that data is not lost or duplicated when it is written to the target directory. Currently only `true` is supported.                                                                  |
| batch_size                       | int     | no       | 1000000                                                   | Maximum number of rows in a file. For SeaTunnel Zeta, the number of rows per file is determined by `batch_size` together with `checkpoint.interval`.                                                                        |
| common-options                   |         | no       | -                                                         | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                                                                               |

### jdbc_url

The JDBC URL to connect to the Redshift database.

### jdbc_user

The JDBC user to connect to the Redshift database.

### jdbc_password

The JDBC password to connect to the Redshift database.

### execute_sql

The SQL to execute after the data is written to S3.

eg:

```sql

COPY target_table FROM 's3://yourbucket${path}' IAM_ROLE 'arn:XXX' REGION 'your region' format as json 'auto';
```

`target_table` is the table name in Redshift.

`${path}` is the path of the file written to S3. please confirm your sql include this variable. and don't need replace it. we will replace it when execute sql.

IAM_ROLE is the role that has permission to access S3.

format is the format of the file written to S3. please confirm this format is same as the file format you set in the configuration.

please refer to [Redshift COPY](https://docs.aws.amazon.com/redshift/latest/dg/r_COPY.html) for more details.

please confirm that the role has permission to access S3.

### path [string]

The target dir path is required.

### bucket [string]

The bucket address of s3 file system, for example: `s3n://seatunnel-test`, if you use `s3a` protocol, this parameter should be `s3a://seatunnel-test`.

### access_key [string]

The access key of s3 file system. If this parameter is not set, please confirm that the credential provider chain can be authenticated correctly, you could check this [hadoop-aws](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)

### secret_key [string]

The secret key of s3 file system. Required when `fs.s3a.aws.credentials.provider` is `org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider`. If this parameter is not set, please confirm that the credential provider chain can be authenticated correctly, you could check this [hadoop-aws](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)

### hadoop_s3_properties [map]

If you need to add a other option, you could add it here and refer to this [Hadoop-AWS](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)

```
hadoop_s3_properties {
  "fs.s3a.buffer.dir" = "/data/st_test/s3a"
 }
```

Please note: `fs.s3a.aws.credentials.provider` and `fs.s3a.endpoint` are read from the top level of the connector config and overwrite any value set in `hadoop_s3_properties`, so configure them as top-level options, as shown in the examples below. `fs.s3a.endpoint` is not declared in the connector's option rule yet, so a job config pre-check may report it as an unknown key even though it is read at runtime.

### file_name_expression [string]

`file_name_expression` describes the file expression which will be created into the `path`. We can add the variable `${now}` or `${uuid}` in the `file_name_expression`, like `test_${uuid}_${now}`,
`${now}` represents the current time, and its format can be defined by specifying the option `filename_time_format`.

Please note that, If `is_enable_transaction` is `true`, we will auto add `${transactionId}_` in the head of the file.

### file_format_type [string]

We supported as the following file types:

`text` `csv` `parquet` `orc` `json`

Please note that, The final file name will end with the file_format_type's suffix, the suffix of the text file is `txt`.

### filename_time_format [string]

When the format in the `file_name_expression` parameter is `xxxx-${now}` , `filename_time_format` can specify the time format of the path, and the default value is `yyyy.MM.dd` . The commonly used time formats are listed as follows:

| Symbol |    Description     |
|--------|--------------------|
| y      | Year               |
| M      | Month              |
| d      | Day of month       |
| H      | Hour in day (0-23) |
| m      | Minute in hour     |
| s      | Second in minute   |

See [Java SimpleDateFormat](https://docs.oracle.com/javase/tutorial/i18n/format/simpleDateFormat.html) for detailed time format syntax.

### field_delimiter [string]

The separator between columns in a row of data. Only needed by `text` and `csv` file format.

### row_delimiter [string]

The separator between rows in a file. Only needed by `text` and `csv` file format.

### partition_by [array]

Partition data based on selected fields

### partition_dir_expression [string]

If the `partition_by` is specified, we will generate the corresponding partition directory based on the partition information, and the final file will be placed in the partition directory.

Default `partition_dir_expression` is `${k0}=${v0}/${k1}=${v1}/.../${kn}=${vn}/`. `k0` is the first partition field and `v0` is the value of the first partition field.

### is_partition_field_write_in_file [boolean]

If `is_partition_field_write_in_file` is `true`, the partition field and the value of it will be written into data file.

For example, if you want to write a Hive Data File, Its value should be `false`.

### sink_columns [array]

Which columns need be written to file, default value is all the columns get from `Transform` or `Source`.
The order of the fields determines the order in which the file is actually written.

### is_enable_transaction [boolean]

If `is_enable_transaction` is true, we will ensure that data will not be lost or duplicated when it is written to the target directory.

Please note that, If `is_enable_transaction` is `true`, we will auto add `${transactionId}_` in the head of the file.

Only support `true` now.

### batch_size [int]

The maximum number of rows in a file. For SeaTunnel Engine, the number of lines in the file is determined by `batch_size` and `checkpoint.interval` jointly decide. If the value of `checkpoint.interval` is large enough, sink writer will write rows in a file until the rows in the file larger than `batch_size`. If `checkpoint.interval` is small, the sink writer will create a new file when a new checkpoint trigger.

### common options

Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.

## Example

For text file format

```hocon

  S3Redshift {
    jdbc_url = "jdbc:redshift://xxx.amazonaws.com.cn:5439/xxx"
    jdbc_user = "xxx"
    jdbc_password = "xxxx"
    execute_sql="COPY table_name FROM 's3://test${path}' IAM_ROLE 'arn:aws-cn:iam::xxx' REGION 'cn-north-1' removequotes emptyasnull blanksasnull maxerror 100 delimiter '|' ;"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    bucket = "s3a://seatunnel-test"
    path="/seatunnel/text"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    row_delimiter="\n"
    partition_dir_expression="${k0}=${v0}"
    is_partition_field_write_in_file=true
    file_name_expression="${transactionId}_${now}"
    file_format_type = "text"
    filename_time_format="yyyy.MM.dd"
    is_enable_transaction=true
  }

```

For parquet file format

```hocon

  S3Redshift {
    jdbc_url = "jdbc:redshift://xxx.amazonaws.com.cn:5439/xxx"
    jdbc_user = "xxx"
    jdbc_password = "xxxx"
    execute_sql="COPY table_name FROM 's3://test${path}' IAM_ROLE 'arn:aws-cn:iam::xxx' REGION 'cn-north-1' format as PARQUET;"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    bucket = "s3a://seatunnel-test"
    path="/seatunnel/parquet"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    row_delimiter="\n"
    partition_dir_expression="${k0}=${v0}"
    is_partition_field_write_in_file=true
    file_name_expression="${transactionId}_${now}"
    file_format_type = "parquet"
    filename_time_format="yyyy.MM.dd"
    is_enable_transaction=true
  }

```

For orc file format

```hocon

  S3Redshift {
    jdbc_url = "jdbc:redshift://xxx.amazonaws.com.cn:5439/xxx"
    jdbc_user = "xxx"
    jdbc_password = "xxxx"
    execute_sql="COPY table_name FROM 's3://test${path}' IAM_ROLE 'arn:aws-cn:iam::xxx' REGION 'cn-north-1' format as ORC;"
    access_key = "xxxxxxxxxxxxxxxxx"
    secret_key = "xxxxxxxxxxxxxxxxx"
    bucket = "s3a://seatunnel-test"
    path="/seatunnel/orc"
    fs.s3a.endpoint="s3.cn-north-1.amazonaws.com.cn"
    fs.s3a.aws.credentials.provider="org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    row_delimiter="\n"
    partition_dir_expression="${k0}=${v0}"
    is_partition_field_write_in_file=true
    file_name_expression="${transactionId}_${now}"
    file_format_type = "orc"
    filename_time_format="yyyy.MM.dd"
    is_enable_transaction=true
  }

```

## Ready-To-Use Job Example

The following job is complete and runs as-is: it generates five rows with FakeSource, writes them as CSV to S3, and then runs a Redshift `COPY` to load the file into the target table. The `${path}` placeholder in `execute_sql` is replaced by the connector — keep it as-is.

1. Add the connector to `${SEATUNNEL_HOME}/config/plugin_config` and install it:

```plugin_config
--seatunnel-connectors--
connector-fake
connector-s3-redshift
--end--
```

```bash
sh bin/install-plugin.sh
```

2. Save the job below as `${SEATUNNEL_HOME}/config/fake-to-redshift.conf`:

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
  S3-Redshift {
    jdbc_url = "jdbc:redshift://your-cluster.region.redshift.amazonaws.com:5439/your_database"
    jdbc_user = "your_user"
    jdbc_password = "your_password"
    execute_sql = "COPY target_table FROM 's3://your-bucket${path}' IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-s3-role' REGION 'your region' format as csv;"
    bucket = "s3a://your-bucket"
    path = "/seatunnel/output"
    fs.s3a.endpoint = "https://s3.amazonaws.com"
    fs.s3a.aws.credentials.provider = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    access_key = "your-access-key"
    secret_key = "your-secret-key"
    file_format_type = "csv"
  }
}
```

3. Run the job:

```bash
sh bin/seatunnel.sh --config config/fake-to-redshift.conf -m local
```

4. Check the result: when the job finishes, `Job Statistic Information` appears in the log, and every row is printed above it.

## Changelog

<ChangeLog />

