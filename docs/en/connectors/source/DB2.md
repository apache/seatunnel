import ChangeLog from '../changelog/connector-jdbc.md';

# DB2

> JDBC DB2 Source Connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Read data from DB2 through JDBC. DB2 requires the IBM `db2jcc` driver; SeaTunnel does not ship it for licensing reasons. Use the `Jdbc` plugin name in the source block and set `driver = "com.ibm.db2.jcc.DB2Driver"`.

## Using Dependency

### For Spark/Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/com.ibm.db2.jcc/db2jcc) has been placed in directory `${SEATUNNEL_HOME}/plugins/`.

### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/com.ibm.db2.jcc/db2jcc) has been placed in directory `${SEATUNNEL_HOME}/lib/`.

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [x] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

> Supports query SQL and can achieve column projection.

## Supported DataSource Info

| Datasource | Supported versions                                   | Driver                  | Url                           | Maven                                                              |
|------------|------------------------------------------------------|-------------------------|-------------------------------|--------------------------------------------------------------------|
| DB2        | Different dependency version has different driver class. | com.ibm.db2.jcc.DB2Driver | jdbc:db2://127.0.0.1:50000/dbname | [Download](https://mvnrepository.com/artifact/com.ibm.db2.jcc/db2jcc) |

## Database Dependency

> Please download the support list corresponding to 'Maven' and copy it to the '$SEATUNNEL_HOME/plugins/jdbc/lib/' working directory<br/>
> For example DB2 datasource: cp db2-connector-java-xxx.jar $SEATUNNEL_HOME/plugins/jdbc/lib/

## Data Type Mapping

|                                            DB2 Data Type                                             | SeaTunnel Data Type |
|------------------------------------------------------------------------------------------------------|---------------------|
| BOOLEAN                                                                                              | BOOLEAN             |
| SMALLINT                                                                                             | SMALLINT            |
| INT<br/>INTEGER<br/>                                                                                 | INT                 |
| BIGINT                                                                                               | BIGINT              |
| DECIMAL<br/>DEC<br/>NUMERIC<br/>NUM                                                                  | DECIMAL(precision, scale) |
| REAL                                                                                                 | FLOAT               |
| FLOAT<br/>DOUBLE<br/>DOUBLE PRECISION<br/>DECFLOAT                                                   | DOUBLE              |
| CHAR<br/>VARCHAR<br/>LONG VARCHAR<br/>CLOB<br/>GRAPHIC<br/>VARGRAPHIC<br/>LONG VARGRAPHIC<br/>DBCLOB<br/>XML | STRING              |
| BLOB<br/>BINARY<br/>VARBINARY                                                                        | BYTES               |
| DATE                                                                                                 | DATE                |
| TIME                                                                                                 | TIME                |
| TIMESTAMP                                                                                            | TIMESTAMP           |
| TIMESTAMP WITH TIME ZONE (Db2 for z/OS; fractional digits after the ninth are truncated) | TIMESTAMP_TZ |
| ROWID                                                                                                | Not supported yet   |

## Source Options

|             Name             |    Type    | Required | Default | Description                                                                                                                                                                |
|------------------------------|------------|----------|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                          | String     | Yes      | -       | JDBC connection URL, for example `jdbc:db2://127.0.0.1:50000/dbname`.                                                                                                     |
| driver                       | String     | Yes      | -       | JDBC driver class name. Use `com.ibm.db2.jcc.DB2Driver` for DB2.                                                                                                           |
| username                     | String     | No       | -       | Username for the DB2 instance. `user` is also accepted as a fallback key for `username`.                                                                                    |
| password                     | String     | No       | -       | Password for the DB2 instance.                                                                                                                                             |
| query                        | String     | No       | -       | SELECT statement used to read data. The column list of the SELECT defines the output schema; select only the columns you need. Required when neither `table_path` nor `table_list` is configured.                                              |
| connection_check_timeout_sec | Int        | No       | 30      | Seconds to wait for the connection check before failing.                                                                                                                   |
| partition_column             | String     | No       | -       | Column used to split data for parallel reading. Supports numeric columns, string columns (with `split.string_split_mode`), and date columns; only one column can be configured.                                          |
| partition_lower_bound        | String     | No       | -       | Lower bound of `partition_column` for range splitting. If not set, SeaTunnel queries the minimum value.                                                                    |
| partition_upper_bound        | String     | No       | -       | Upper bound of `partition_column` for range splitting. If not set, SeaTunnel queries the maximum value.                                                                    |
| partition_num                | Int        | No       | 10      | Number of source splits used in parallel reading. Defaults to `10`. Increase this value if `env.parallelism` is larger and you want one split per reader task.              |
| fetch_size                   | Int        | No       | 0       | JDBC fetch size for the query. `0` means use the JDBC driver default. Use a positive value to reduce database round-trips for large result sets.                            |
| properties                   | Map        | No       | -       | Extra JDBC connection properties. When the same key appears in both `properties` and `url`, the precedence is driver-specific.                                             |
| use_regex                                  | Boolean    | No       | false   | Control regular expression matching for table_path. When set to `true`, the table_path will be treated as a regular expression pattern. When set to `false` or not specified, the table_path will be treated as an exact path (no regex matching).                                                                                                                                   |
| table_path                                 | String     | No       | -       | Full table path, for example `test_schema.table1`. The DB2 connection is already bound to a database by the JDBC URL, so use the `schema.table` form. It can be used alone or together with `query`.                                                                                                                              |
| table_list                                 | Array      | No       | -       | The list of tables to be read, you can use this configuration instead of `table_path`. Example: `[{ table_path = "test_schema.table1"}, {table_path = "test_schema.table2", query = "select id, name from test_schema.table2"}]`.                                                                                                   |
| where_condition                            | String     | No       | -       | Common row filter conditions for all tables/queries, must start with `where`. For example `where id > 100`.                                                                                                                                                       |
| split.size                                 | Int        | No       | 8096    | Target rows per split when the dynamic splitter is used.                                                                                                                                                                                                          |
| split.even-distribution.factor.lower-bound | Double     | No       | 0.05    | The lower bound of the chunk key distribution factor. If the distribution factor is greater than or equal to this lower bound (i.e., (MAX(id) - MIN(id) + 1) / row count), the table chunks are optimized for even distribution; otherwise sampling-based sharding is used when the estimated shard count exceeds `split.sample-sharding.threshold`. |
| split.even-distribution.factor.upper-bound | Double     | No       | 100     | The upper bound of the chunk key distribution factor. If the distribution factor is less than or equal to this upper bound, the table chunks are optimized for even distribution; otherwise sampling-based sharding is used when the estimated shard count exceeds `split.sample-sharding.threshold`. |
| split.sample-sharding.threshold            | Int        | No       | 1000    | The threshold of estimated shard count to trigger the sample sharding strategy. When the distribution factor is outside the bounds specified by the even-distribution factor bounds and the estimated shard count (approximate row count / chunk size) exceeds this threshold, the sample sharding strategy is used. |
| split.allow-sampling                       | Boolean    | No       | true    | Whether to allow sampling-based sharding for uneven split keys. When set to `false`, SeaTunnel falls back to iterative uneven chunk splitting.                                                                                                                    |
| split.inverse-sampling.rate                | Int        | No       | 1000    | The inverse of the sampling rate used in the sample sharding strategy. For example, `1000` means a 1/1000 sampling rate is applied during the sampling process.                                                                                                   |
| common-options               |            | No       | -       | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.                                          |

### Tips

> If `partition_column` is not set, the source reads with one split. If it is set, SeaTunnel splits the table into exactly `partition_num` (default 10) splits regardless of `env.parallelism`; the number of splits that read concurrently is then bounded by `min(partition_num, env.parallelism)` — extra reader slots either sit idle (when `parallelism > partition_num`) or pick up more than one split sequentially (when `parallelism < partition_num`). The two are independent, not "the greater of the two."

## Task Example

### Simple

This example queries all fields of `type_bin` in DB2 with two parallel readers and prints them to the console.

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:db2://127.0.0.1:50000/dbname"
    driver = "com.ibm.db2.jcc.DB2Driver"
    connection_check_timeout_sec = 100
    username = "db2inst1"
    password = "123456"
    query = "select * from type_bin"
  }
}

sink {
  Console {}
}
```

### Parallel Reading By Numeric Column

Read the table in parallel by a numeric `partition_column` and let SeaTunnel pick the lower and upper bounds for you.

```hocon
source {
  Jdbc {
    url = "jdbc:db2://127.0.0.1:50000/dbname"
    driver = "com.ibm.db2.jcc.DB2Driver"
    username = "db2inst1"
    password = "123456"
    query = "select * from type_bin"
    partition_column = "id"
    partition_num = 10
  }
}
```

### Parallel Reading With Explicit Bounds

Provide explicit `partition_lower_bound` and `partition_upper_bound` to avoid the extra `MIN`/`MAX` query SeaTunnel otherwise issues to learn the column range.

```hocon
source {
  Jdbc {
    url = "jdbc:db2://127.0.0.1:50000/dbname"
    driver = "com.ibm.db2.jcc.DB2Driver"
    username = "db2inst1"
    password = "123456"
    query = "select * from type_bin"
    partition_column = "id"
    partition_lower_bound = 1
    partition_upper_bound = 500
    partition_num = 10
  }
}
```

## Changelog

<ChangeLog />
