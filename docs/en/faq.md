# FAQ

## Where can I get help and join the community?
Use these entry points first:

- Issue tracking: [GitHub Issues](https://github.com/apache/seatunnel/issues)
- Long-form discussion: [dev mailing list](https://lists.apache.org/list.html?dev@seatunnel.apache.org)
- Stable onboarding path: [Contribution Path](./developer/contribution-path.md)
- Contributor onboarding: [Developer Setup](./developer/setup.md) and [Contribute Plugin](./developer/contribute-plugin.md)

## What data sources and destinations does SeaTunnel support?
SeaTunnel supports various data sources and destinations. You can find a detailed list on the following list:
- Supported data sources (Source): [Source List](./connectors/source-overview.md)
- Supported data destinations (Sink): [Sink List](./connectors/sink-overview.md)

## Does SeaTunnel support batch and streaming processing?
SeaTunnel supports both batch and streaming processing modes. You can select the appropriate mode based on your specific business scenarios and needs. Batch processing is suitable for scheduled data integration tasks, while streaming processing is ideal for real-time integration and Change Data Capture (CDC).

## Is it necessary to install engines like Spark or Flink when using SeaTunnel?
Spark and Flink are not mandatory. SeaTunnel supports Zeta, Spark, and Flink as integration engines, allowing you to choose one based on your needs. The community highly recommends Zeta, a new generation high-performance integration engine specifically designed for integration scenarios. Zeta is affectionately called "Ultraman Zeta" by community users! The community offers extensive support for Zeta, making it the most feature-rich option.

## Can I create jobs in the Web UI?

SeaTunnel Engine (Zeta) includes a Web UI for inspecting running and finished jobs, job
details, and cluster health. To create a job, write a job configuration and submit it
with the CLI or REST API. Use the same interfaces for stop, savepoint, and restore
operations.

| SeaTunnel version | Built-in Web UI |
| --- | --- |
| [2.3.13](https://seatunnel.apache.org/docs/2.3.13/engines/zeta/web-ui/) | Inspect running and finished jobs, job configuration and logs, and master and worker status. Enable the engine HTTP service and open `/#/overview`. |
| [3.0.0](https://seatunnel.apache.org/docs/3.0.0/engines/zeta/web-ui/) | Inspect the job DAG, configuration, exceptions, logs, and available realtime metrics. |
| [3.1.0](https://seatunnel.apache.org/docs/3.1.0/engines/zeta/web-ui/) | Provides the inspection features above and redirects encoded Web UI fragment paths such as `/%23/overview` back to the UI route. |

Use the address of the Zeta engine's HTTP service, including its configured context path
if present. See [REST API and Web UI](./engines/zeta/rest-api-and-web-ui.md) for connection and
job management instructions. The separately installed Apache SeaTunnel Web subproject
has been [retired](https://mail-archive.com/dev@seatunnel.apache.org/msg01327.html).

## What data transformation functions does SeaTunnel provide?
SeaTunnel supports multiple data transformation functions, including field mapping, data filtering, data format conversion, and more. You can implement data transformations through the `transform` module in the configuration file. For more details, refer to the SeaTunnel [Transform Documentation](./transforms/overview.md).

## Can SeaTunnel support custom data cleansing rules?
Yes, SeaTunnel supports custom data cleansing rules. You can configure custom rules in the `transform` module, such as cleaning up dirty data, removing invalid records, or converting fields.

## Does SeaTunnel support real-time incremental integration?
SeaTunnel supports incremental data integration. For example, the CDC connector allows real-time capture of data changes, which is ideal for scenarios requiring real-time data integration.

## What CDC data sources are currently supported by SeaTunnel?
SeaTunnel currently supports MongoDB CDC, MySQL CDC, OpenGauss CDC, Oracle CDC, PostgreSQL CDC, SQL Server CDC, TiDB CDC, DB2 CDC, OceanBase CDC, Vitess CDC, and more. For more details, refer to the [Source List](./connectors/source-overview.md).

## How do I enable permissions required for SeaTunnel CDC integration?
Please refer to the official SeaTunnel documentation for the necessary steps to enable permissions for each connector’s CDC functionality.

## Does SeaTunnel support CDC from MySQL replicas? How are logs pulled?
Yes, SeaTunnel supports CDC from MySQL replicas by subscribing to binlog logs, which are then parsed on the SeaTunnel server.

## Does SeaTunnel support CDC integration for tables without primary keys?
Yes, with limitations. Without a unique key the downstream sink cannot tell apart two identical rows, so updates and deletes may affect both of them. For a table without a primary key, the JDBC-based CDC connectors (MySQL, OpenGauss, PostgreSQL, Oracle, SQL Server, DB2) fall back to a non-nullable unique-key column as the snapshot split column; when no suitable key column exists, the table is read as a single snapshot split. You can also point the splitter at a column explicitly with `table-names-config.primaryKeys` or `snapshotSplitColumn`. Two further limitations apply: parallel snapshot reading needs such a key column, and `exactly_once = true` requires a primary key or a non-nullable unique key, otherwise the job fails at startup.

## Does SeaTunnel support automatic table creation?
Before starting an integration task, you can select different handling schemes for existing table structures on the target side, controlled via the `schema_save_mode` parameter. Available options include:
- **`RECREATE_SCHEMA`**: Creates the table if it does not exist; if the table exists, it is deleted and recreated.
- **`CREATE_SCHEMA_WHEN_NOT_EXIST`**: Creates the table if it does not exist; skips creation if the table already exists.
- **`ERROR_WHEN_SCHEMA_NOT_EXIST`**: Throws an error if the table does not exist.
- **`IGNORE`**: Ignores table handling.
  Many connectors currently support automatic table creation. Refer to the specific connector documentation, such as [Jdbc sink](./connectors/sink/Jdbc.md#schema_save_mode-enum), for more information.
  For cross-sink behavior and the relationship with `generate_sink_sql`, see [Sink Write Modes and Save Modes](./connectors/common-options/sink-write-modes.md).

## Does SeaTunnel support handling existing data before starting a data integration task?
Yes, you can specify different processing schemes for existing data on the target side before starting an integration task, controlled via the `data_save_mode` parameter. Available options include:
- **`DROP_DATA`**: Retains the database structure but deletes the data.
- **`APPEND_DATA`**: Retains both the database structure and data.
- **`CUSTOM_PROCESSING`**: User-defined processing.
- **`ERROR_WHEN_DATA_EXISTS`**: Throws an error if data already exists.

  Many connectors support handling existing data; please refer to the respective connector documentation, such as [Jdbc sink](https://seatunnel.apache.org/docs/connectors/sink/Jdbc#data_save_mode-enum).
  Note: for JDBC sink, when sink `query` is configured (custom write SQL), save mode handling is currently not applied, so `CUSTOM_PROCESSING`/`custom_sql` will not be executed.
  For connector support boundaries and file/object-storage sink behavior, see [Sink Write Modes and Save Modes](./connectors/common-options/sink-write-modes.md).

## Should I use `generate_sink_sql` or `query` in JDBC Sink?
Use `generate_sink_sql = true` with `database`, `table`, and usually `primary_keys` when you want SeaTunnel to generate INSERT, UPSERT, UPDATE, and DELETE statements and apply save mode handling. Use `query` only when you must fully control the per-row SQL statement. Do not configure both modes. For the complete decision table, see [Sink Write Modes and Save Modes](./connectors/common-options/sink-write-modes.md).

## Does SeaTunnel support exactly-once consistency?
SeaTunnel supports exactly-once consistency for some data sources, such as MySQL and PostgreSQL, ensuring data consistency during integration. Note that exactly-once consistency depends on the capabilities of the underlying database.

## Why does an Oracle JDBC job fail during login with `Connection reset by peer` and `Authentication lapse`?
On some Java 8 hosts, the Oracle JDBC driver can block while obtaining secure random data for login authentication. If the operating system entropy supply is low, the client may not send the final authentication response before Oracle or an intermediate network device closes the connection.

This is usually an environment problem rather than a SeaTunnel configuration error. For Zeta jobs, add the following option to the JVM that opens the Oracle connection:

```text
-Djava.security.egd=file:/dev/./urandom
```

For a job submitted with `seatunnel.sh`, start with `$SEATUNNEL_HOME/config/jvm_client_options`; if the connection is opened by an engine process, also update the corresponding server JVM options. See [Configure The JVM Options](./engines/zeta/user-command.md#configure-the-jvm-options). Restoring the host entropy supply, for example with the operating system's `rngd` service, is also recommended. `connection_check_timeout_sec` does not control this login phase.

## Can SeaTunnel execute scheduled tasks?
You can use Linux cron jobs to achieve periodic data integration, or leverage scheduling tools like Apache DolphinScheduler or Apache Airflow to manage complex scheduled tasks.

## I encountered an issue with SeaTunnel that I cannot resolve. What should I do?
If you encounter issues with SeaTunnel, here are a few ways to get help:
1. Search the [Issue List](https://github.com/apache/seatunnel/issues) or [Mailing List](https://lists.apache.org/list.html?dev@seatunnel.apache.org) to see if someone else has faced a similar issue.
2. If you cannot find an answer, reach out to the community through [these methods](https://github.com/apache/seatunnel#contact-us).

## How do I declare variables?
Would you like to declare a variable in SeaTunnel's configuration and dynamically replace it at runtime? This feature is commonly used in both scheduled and ad-hoc offline processing to replace time, date, or other variables. Here's an example:

Define the variable in the configuration. For example, in an SQL transformation (the value in any "key = value" pair in the configuration file can be replaced with variables):

```plaintext
...
transform {
  Sql {
    query = "select * from dual where city ='${city}' and dt = '${date}'"
  }
}
...
```

To start SeaTunnel in Zeta Local mode with variables:

```bash
$SEATUNNEL_HOME/bin/seatunnel.sh \
-c $SEATUNNEL_HOME/config/your_app.conf \
-m local \
-i city=Singapore \
-i date=20231110
```

Use the `-i` or `--variable` parameter with `key=value` to specify the variable's value, where `key` matches the variable name in the configuration. For details, see: [SeaTunnel Variable Configuration](./introduction/concepts/config.md)

## How can I write multi-line text in the configuration file?
If the text is long and needs to be wrapped, you can use triple quotes to indicate the beginning and end:

```plaintext
var = """
Apache SeaTunnel is a
next-generation high-performance,
distributed, massive data integration tool.
"""
```

## How do I perform variable substitution in multi-line text?
Performing variable substitution in multi-line text can be tricky because variables cannot be enclosed within triple quotes:

```plaintext
var = """
your string 1
"""${your_var}""" your string 2"""
```

For more details, see: [lightbend/config#456](https://github.com/lightbend/config/issues/456).


## Where should I start if I want to learn SeaTunnel source code?
SeaTunnel features a highly abstracted and well-structured architecture, making it an excellent choice for learning big data architecture. You can start by exploring and debugging the `seatunnel-examples` module: `SeaTunnelEngineLocalExample.java`. For more details, refer to the [SeaTunnel Contribution Guide](https://seatunnel.apache.org/docs/developer/setup).

## Do I need to understand all of SeaTunnel’s source code if I want to develop my own source, sink, or transform?
No, you only need to focus on the interfaces for source, sink, and transform. If you want to develop your own connector (Connector V2) for the SeaTunnel API, refer to the **[Connector Development Guide](https://github.com/apache/seatunnel/blob/dev/seatunnel-connectors-v2/README.md)**.
