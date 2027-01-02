---
title: Troubleshooting Guide
---

# Troubleshooting Guide

This page collects the most common errors new users hit when installing, configuring, and running SeaTunnel jobs, together with verified fixes. Before opening a GitHub issue, search this page and the [FAQ](faq.md) — your problem is likely already covered here.

> Can't find your error? Collect the information listed in [Asking the Community for Help](#asking-the-community-for-help) and reach out via [GitHub Issues](https://github.com/apache/seatunnel/issues) or [Slack](https://s.apache.org/seatunnel-slack).

## Plugin And Dependency Errors

### `ClassNotFoundException` or `PluginClassNotFoundException`

**Symptom**: The job fails to start with a stack trace like:

```text
java.lang.ClassNotFoundException: org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceFactory
```

**Cause**: The connector jar is not in `${SEATUNNEL_HOME}/connectors/`.

**Fix**:

1. Add the connector name to `${SEATUNNEL_HOME}/config/plugin_config` (for example `connector-jdbc`).
2. Run `sh bin/install-plugin.sh`.
3. Confirm the jar now exists under `${SEATUNNEL_HOME}/connectors/` (before 2.3.5: `connectors/seatunnel/`), then resubmit the job.

If the jar exists but the class is still missing, the connector jar and the SeaTunnel version may be mismatched — all connector versions must match your SeaTunnel release version.

### `No suitable driver` / JDBC driver missing

**Symptom**:

```text
java.sql.SQLException: No suitable driver found for jdbc:mysql://...
```

**Cause**: JDBC connectors do not bundle database vendor drivers for licensing reasons.

**Fix**: Download the driver jar for your database and put it into `${SEATUNNEL_HOME}/lib/`, then restart the job. Driver jar placement is described in each JDBC-based connector doc, for example [JDBC source](connectors/source/Jdbc.md).

### `install-plugin.sh` download fails or is too slow

**Fix**:

- Point the script at a Maven mirror: `SEATUNNEL_MAVEN_REPOSITORY=https://<mirror>/maven2 sh bin/install-plugin.sh`
- Or download connector jars manually from the [Apache Maven repository](https://repo.maven.apache.org/maven2/org/apache/seatunnel/) and place them in `${SEATUNNEL_HOME}/connectors/`.
- For a minimal first run you only need `connector-fake` and `connector-console` — edit `config/plugin_config` to comment out everything else.

See [Deployment](getting-started/locally/deployment.md) for details.

## Startup And Connection Errors

### `JAVA_HOME is not set` or wrong Java version

SeaTunnel requires **Java 11 or Java 17**. Verify your setup:

```bash
echo $JAVA_HOME
java -version
```

Note that clicking "Java Download" on java.com installs the latest version, which may be unsupported. Prefer a pinned JDK from [Adoptium Temurin](https://adoptium.net/temurin/releases/) (Java 17), set `JAVA_HOME`, then start SeaTunnel again.

### Port `5801` already in use

**Symptom**: The Zeta cluster fails to start with `Address already in use`.

**Fix**: Port 5801 is the Zeta cluster communication port, configured in `config/seatunnel.yaml` (`seatunnel.engine` → `port`). Either stop the process occupying it or change the port, then restart. If you also enabled the HTTP service, check the configured HTTP port (default `8080`) the same way.

### `Connection refused` when submitting to a remote Zeta cluster

**Fix**: `bin/seatunnel.sh` submits jobs through the cluster client port (default `5801`). Verify that:

1. The cluster is running (`curl http://<master>:8080/overview` if the HTTP service is enabled).
2. `config/seatunnel.yaml` on the client points to the correct master address.
3. Firewalls allow the port between client and cluster.

See [SeaTunnel Engine (Zeta) Deployment](engines/zeta/deployment.md).

## Runtime Errors

### Checkpoint timeout or frequent job restarts

**Possible causes and fixes**:

- Source is slow or the downstream sink back-pressures. Check throughput in the [Web UI](engines/zeta/web-ui.md) or REST API, and increase `parallelism` in the `env` block.
- Storage for checkpoint files is unreachable — verify the storage backend configuration in `config/seatunnel.yaml`.
- Increase `checkpoint.interval` to reduce checkpoint pressure on large jobs.

### `OutOfMemoryError`

**Fix**:

- Increase JVM heap via `config/jvm_options` (server side) and `config/jvm_client_options` (client side).
- Lower `parallelism` for memory-heavy connectors, or reduce reader batch sizes (check the connector's options, such as `fetch_size` for JDBC).
- For large single-table reads, enable user-defined split options where the connector supports them.

## CDC Errors

### CDC job fails with `Access denied` or binlog errors

CDC requires a database account with the correct privileges, for example for MySQL:

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'user'@'%';
```

Also confirm binlog is enabled (`log_bin = ON`) and the account can read it. See the permission section of each CDC connector doc, for example [MySQL CDC](connectors/source/MySQL-CDC.md).

### Timezone mismatch (data is off by N hours)

Set the server timezone in the connector options, for example `server-time-zone = "Asia/Shanghai"` for MySQL CDC, and keep the JVM and database timezones consistent. Timezone handling details are described in each CDC connector's options.

### CDC on a table without a primary key

Jobs may fail at startup when `exactly_once = true` is set but the table has no primary key or non-nullable unique key. See [the FAQ entry on primary keys](faq.md) for workarounds (`table-names-config.primaryKeys`, `snapshotSplitColumn`).

## Asking The Community For Help

When the guides above don't cover your case, please include:

1. SeaTunnel version (`bin/seatunnel.sh --version` or the version in the release package name).
2. The engine you use (Zeta / Flink / Spark) and the job mode (batch / streaming).
3. The full job config with passwords removed.
4. The complete stack trace from the client and, if available, the master/worker logs.
5. What you already tried from this page.
