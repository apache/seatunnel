import ChangeLog from '../changelog/connector-cdc-tidb.md';

# TiDB CDC

> TiDB CDC source connector

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink<br/>

## Description

The TiDB CDC connector reads snapshot data and incremental change events from TiDB by talking to its TiKV placement-driver (PD) and TiKV nodes through the `tikv-client-java` Java client. It supports parallel snapshot reads and streaming consumption, and is the recommended way to bring TiDB tables into a SeaTunnel pipeline.

## Supported DataSource Info

| Datasource       | Supported versions                                                                                                                                   | Driver                   | Url                              | Maven                                                                |
|------------------|------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------|----------------------------------|----------------------------------------------------------------------|
| MySQL            | <li> [MySQL](https://dev.mysql.com/doc): 5.5, 5.6, 5.7, 8.0.x </li><li> [RDS MySQL](https://www.alibabacloud.com/help/en/rds/apsaradb-rds-for-mysql/): 5.6, 5.7, 8.0.x </li> | com.mysql.cj.jdbc.Driver | jdbc:mysql://localhost:3306/test | https://mvnrepository.com/artifact/mysql/mysql-connector-java/8.0.28 |
| tikv-client-java | 3.2.0                                                                                                                                                | -                        | -                                | https://mvnrepository.com/artifact/org.tikv/tikv-client-java/3.2.0   |

## Using Dependency

### Install JDBC Driver

#### For Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) and the [tikv-client-java jar package](https://mvnrepository.com/artifact/org.tikv/tikv-client-java/3.2.0) have been placed in directory `${SEATUNNEL_HOME}/plugins/`.

#### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) and the [tikv-client-java jar package](https://mvnrepository.com/artifact/org.tikv/tikv-client-java/3.2.0) have been placed in directory `${SEATUNNEL_HOME}/lib/`.

Please download and put the MySQL driver and `tikv-client-java` in the directory required by your engine.

## Key features

- [ ] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Clustered primary keys

For TiDB clustered non-integer or composite primary keys, missing primary-key values are restored from the complete record key during both snapshot and streaming reads. Values already present in the row image are preserved, including original strings under new collations. Integer primary keys and non-clustered primary keys keep their existing decoding behavior.

The connector uses the existing JDBC connection options to read the table's `TIDB_PK_TYPE` metadata once during source creation; no additional configuration is required. TiDB versions before 5.0 do not support common handles and retain the integer-handle behavior.

A streaming `DELETE` that carries neither `value` nor `oldValue` can only rebuild primary-key components that the record key encodes reversibly. A string component is reversible only when the key bytes are the stored value: the `binary` collation stores them directly, while a collation that orders by weights does not. A `*_bin` collation is a padding collation for `VARCHAR` and `TEXT`, so it drops trailing spaces from the key (a stored `'bob '` is encoded like `'bob'`); only `CHAR`, whose stored value is space-trimmed by the type itself, stays reversible under `*_bin`. When the component is not reversible, the connector fails the row with an explicit error naming the table, column, collation and record key instead of emitting a wrong primary key.

## Data Type Mapping

| MySQL Data Type                                                                              | SeaTunnel Data Type |
|----------------------------------------------------------------------------------------------|---------------------|
| BIT(1)<br/>TINYINT(1)                                                                        | BOOLEAN             |
| TINYINT                                                                                      | TINYINT             |
| TINYINT UNSIGNED<br/>SMALLINT                                                                | SMALLINT            |
| SMALLINT UNSIGNED<br/>MEDIUMINT<br/>MEDIUMINT UNSIGNED<br/>INT<br/>INTEGER<br/>YEAR          | INT                 |
| INT UNSIGNED<br/>INTEGER UNSIGNED<br/>BIGINT                                                 | BIGINT              |
| BIGINT UNSIGNED                                                                              | DECIMAL(20, 0)      |
| DECIMAL(p, s) <br/>DECIMAL(p, s) UNSIGNED <br/>NUMERIC(p, s) <br/>NUMERIC(p, s) UNSIGNED     | DECIMAL(p, s)       |
| FLOAT<br/>FLOAT UNSIGNED                                                                     | FLOAT               |
| DOUBLE<br/>DOUBLE UNSIGNED<br/>REAL<br/>REAL UNSIGNED                                        | DOUBLE              |
| CHAR<br/>VARCHAR<br/>TINYTEXT<br/>MEDIUMTEXT<br/>TEXT<br/>LONGTEXT<br/>ENUM<br/>JSON         | STRING              |
| DATE                                                                                         | DATE                |
| TIME(s)                                                                                      | TIME(s)             |
| DATETIME<br/>TIMESTAMP(s)                                                                    | TIMESTAMP(s)        |
| BINARY<br/>VARBINARY<br/>BIT(p)<br/>TINYBLOB<br/>MEDIUMBLOB<br/>BLOB<br/>LONGBLOB<br/>GEOMETRY | BYTES             |

## Source Options

| Name                          | Type    | Required | Default  | Description                                                                                                                                                                                                                                                                                                              |
|-------------------------------|---------|----------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                           | String  | Yes      | -        | MySQL-compatible JDBC URL used to discover table metadata. Example: `jdbc:mysql://tidb0:4000/inventory`.                                                                                                                                                                                                                  |
| username                      | String  | Yes      | -        | Username used to connect to the TiDB server.                                                                                                                                                                                                                                                                             |
| driver                        | String  | No       | -        | JDBC driver class used for table metadata discovery, for example `com.mysql.cj.jdbc.Driver`. The examples in this document set it explicitly.                                                                                                                                                                              |
| password                      | String  | Yes      | -        | Password used to connect to the TiDB server.                                                                                                                                                                                                                                                                             |
| pd-addresses                  | String  | Yes      | -        | TiKV placement-driver (PD) endpoints, comma-separated, e.g. `pd0:2379,pd1:2379`. The value must not be empty or whitespace-only.                                                                                                                                                                                                                                          |
| database-name                 | String  | Yes      | -        | Name of the TiDB database to monitor. The value must not be empty or whitespace-only.                                                                                                                                                                                                                                                                                     |
| table-name                    | String  | Yes      | -        | Table name to monitor inside `database-name`. Do not include the database name. The value must not be empty or whitespace-only.                                                                                                                                                                                                                                          |
| startup.mode                  | Enum    | No       | INITIAL  | Optional startup mode for the TiDB CDC consumer. Valid values are `initial`, `earliest`, `latest`. `initial` snapshots historical data first, then keeps reading incremental changes. `earliest` starts from the earliest available offset. `latest` skips the initial snapshot and only consumes new changes from now on.    |
| batch-size-per-scan           | Int     | No       | 1000     | Number of rows fetched per scan request against TiKV.                                                                                                                                                                                                                                                                     |
| tikv.grpc.timeout_in_ms        | Long    | No       | -        | TiKV gRPC client timeout in milliseconds. Increase it when TiKV is slow to respond under load.                                                                                                                                                                                                                            |
| tikv.grpc.scan_timeout_in_ms   | Long    | No       | -        | TiKV gRPC scan timeout in milliseconds. Increase it when large scans time out.                                                                                                                                                                                                                                            |
| tikv.batch_get_concurrency    | Integer | No       | -        | Concurrency for TiKV `BatchGet` requests. Tune upward when reads are bottlenecked by TiKV CPU.                                                                                                                                                                                                                            |
| tikv.batch_scan_concurrency    | Integer | No       | -        | Concurrency for TiKV `BatchScan` requests. Tune upward when snapshot reads are bottlenecked by TiKV CPU.                                                                                                                                                                                                                  |

## Task Example

### Simple

This example streams CDC events from a TiDB table into a JDBC sink. Set `job.mode = "STREAMING"` and a checkpoint interval so incremental events flow continuously.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  TiDB-CDC {
    plugin_output = "products_tidb_cdc"
    url = "jdbc:mysql://tidb0:4000/tidb_cdc"
    driver = "com.mysql.cj.jdbc.Driver"
    tikv.grpc.timeout_in_ms = 20000
    pd-addresses = "pd0:2379"
    username = "root"
    password = ""
    database-name = "tidb_cdc"
    table-name = "tidb_cdc_e2e_source_table"
  }
}

sink {
  Jdbc {
    plugin_input = "products_tidb_cdc"
    url = "jdbc:mysql://tidb0:4000/tidb_cdc"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "root"
    password = ""
    database = "tidb_cdc"
    table = "tidb_cdc_e2e_sink_table"
    generate_sink_sql = true
    primary_keys = ["id"]
  }
}
```

### Start From Latest Offset

Use `startup.mode = "latest"` when only new changes are needed and the historical snapshot should be skipped.

```hocon
source {
  TiDB-CDC {
    url = "jdbc:mysql://tidb0:4000/tidb_cdc"
    driver = "com.mysql.cj.jdbc.Driver"
    pd-addresses = "pd0:2379"
    username = "root"
    password = ""
    database-name = "tidb_cdc"
    table-name = "tidb_cdc_e2e_source_table"
    startup.mode = "latest"
  }
}
```

## Notes

- TiDB CDC reads one table per source block. Use multiple `TiDB-CDC` source blocks if one job needs to capture multiple tables.
- `startup.mode = "specific"` is not a valid TiDB CDC option. Use `initial`, `earliest`, or `latest`.
- Tune `tikv.grpc.*` and `tikv.batch_*_concurrency` only when the default TiKV client settings are not enough for your cluster.

## Changelog

<ChangeLog />
