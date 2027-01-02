---
title: OpenLineage Lineage Reporting
---

# OpenLineage Lineage Reporting

SeaTunnel can emit table-level OpenLineage `RunEvent` records to any OpenLineage-compatible
receiver. The feature is disabled by default. When it is disabled, SeaTunnel does not create a
lineage network call or a lineage-specific background thread, and existing job behavior is
unchanged.

## Configuration

The following options are available in a job `env` block unless noted otherwise.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `openlineage_enabled` | Boolean | `false` | Enables OpenLineage reporting. |
| `openlineage_transport` | String | `http` | Transport name selected from the `LineageBackend` SPI. |
| `openlineage_url` | String | None | Base URL of the OpenLineage receiver. Required when reporting is enabled. |
| `openlineage_namespace` | String | `seatunnel` | OpenLineage job namespace. |
| `openlineage_auth_token` | String | None | Receiver bearer token. It may come only from an environment variable or cluster configuration. |
| `openlineage_timeout_ms` | Int | `10000` | Timeout for one send attempt, in milliseconds. Must be from 1 through 60000. Values outside that range are rejected, not clamped. |
| `openlineage_retry_times` | Int | `3` | Number of retries after a failed send. Must be from 0 through 10. Values outside that range are rejected, not clamped. |
| `openlineage_run_facet` | String | `seatunnel_properties` | Name of the custom run facet. |
| `openlineage_run_properties` | Map | None | Custom properties copied to the run facet. |
| `openlineage_heartbeat_min_interval_ms` | Long | `3600000` | Minimum interval between streaming-job heartbeat events, in milliseconds. `0` disables heartbeat reporting. |
| `openlineage_producer` | String | `https://seatunnel.apache.org/<version>` | OpenLineage producer identifier. The default is derived from the running SeaTunnel version at runtime. |
| `openlineage_job_name_per_output` | Boolean | `false` | Zeta only. Reports each output under its own job name, `<job name>::<output namespace>/<output name>`, instead of the shared job name. Enable it for a receiver that keeps one current run per job, where a job with several outputs would otherwise show only one of them. |

A job turns reporting on in its `env` block. No events are emitted by this module alone; engine support arrives with [Zeta (PR #12209)](https://github.com/apache/seatunnel/pull/12209) and [Flink (PR #12210)](https://github.com/apache/seatunnel/pull/12210).

```hocon
env {
  openlineage_enabled = true
  openlineage_url = "http://lineage.example/api/v1/lineage"
}
```

Values are resolved independently with this precedence:

```text
job env {} > process environment > cluster configuration > default
```

Cluster configuration is the engine file, not the job file:

- Zeta reads the `seatunnel.engine.openlineage` block from `config/seatunnel.yaml`. [PR #12209](https://github.com/apache/seatunnel/pull/12209) wires that block into lineage resolution.
- Flink reads keys prefixed with `openlineage.` from the Flink cluster configuration. Flink 1.20 and later load `config.yaml`; older versions load `flink-conf.yaml`. [PR #12210](https://github.com/apache/seatunnel/pull/12210) wires those keys.

A malformed `openlineage_enabled` in the process environment or cluster configuration disables reporting and logs a warning that names the key. The same malformed value in the job `env {}` fails resolution. When reporting resolves to disabled, the other options are not validated, so a bad environment timeout cannot fail a job that never enables lineage. When reporting is enabled, a malformed or out-of-range environment or cluster value still fails resolution.

The token is the exception to this rule. `openlineage_auth_token` is resolved as
`OPENLINEAGE_AUTH_TOKEN` > cluster configuration. `LineageConfig.resolve` rejects a token in a job
`env {}` block when resolving lineage configuration. Engine integrations must invoke this validation
before persisting job configuration or serializing it into a Flink JobGraph, even when lineage
reporting is disabled. The option rule alone does not enforce this validation.

When a token is configured and reporting is enabled, the receiver URL and transport are resolved
from process environment, cluster configuration, then defaults. A job-level URL or transport must
match these trusted values; otherwise configuration resolution fails. The transport comparison is
case-insensitive. The URL comparison lower-cases the scheme and host, ignores a trailing slash,
and treats an explicit default port (`:80` for http, `:443` for https) as the same receiver as the
port-less URL.
The comparison is skipped when reporting is disabled. Put the receiver URL beside the token in
trusted configuration instead of only in the job. This check also applies when Flink re-resolves
credentials on the JobManager. Tokens remain outside the serialized JobGraph. Without a token,
job-level receiver overrides remain supported; this is not a general restriction on outbound network
destinations.

Lineage delivery is unconditionally best effort, and there is deliberately no option to change that.
A receiver or network failure is contained at the engine integration boundary and reported as a
warning, so it can never change the outcome of the data-processing job.
Zeta uses two delivery threads, queues at most 64 waiting jobs, and coalesces pending heartbeats per
job. On saturation, a lifecycle event can replace a queued heartbeat-only job. If no such job is
available, the new event is dropped and logged. Shutdown and failed delivery after the configured
retries can also lose events.


For Zeta, a job already being delivered drains its pending lifecycle events in the same worker.
Job overrides of `openlineage_timeout_ms` and `openlineage_retry_times` are rejected outside 1
through 60000 milliseconds and 0 through 10 retries; the defaults remain 10000 ms and 3 retries.
For a job that enables reporting, Zeta also rejects an override above the process-environment
value, then the cluster value, then that default. It reads those caps even when the same
environment or cluster configuration sets `openlineage_enabled` to false, so a disabled cluster
default cannot replace a configured cap with 10000 ms and 3 retries. A job that leaves reporting
disabled does not use the shared lineage pool and is not failed for exceeding the cap.
Heartbeat metrics use one shared collection deadline bounded by the effective timeout. Missing
worker metrics are logged and statistics are omitted, while the heartbeat can still be sent.
Heartbeat throttling counts send attempts, not HTTP acknowledgements: queued or evicted heartbeats
do not advance it.

### Environment variable names

The environment variable name is the upper-case option name:

| Option | Environment variable |
| --- | --- |
| `openlineage_enabled` | `OPENLINEAGE_ENABLED` |
| `openlineage_transport` | `OPENLINEAGE_TRANSPORT` |
| `openlineage_url` | `OPENLINEAGE_URL` |
| `openlineage_namespace` | `OPENLINEAGE_NAMESPACE` |
| `openlineage_auth_token` | `OPENLINEAGE_AUTH_TOKEN` |
| `openlineage_timeout_ms` | `OPENLINEAGE_TIMEOUT_MS` |
| `openlineage_retry_times` | `OPENLINEAGE_RETRY_TIMES` |
| `openlineage_run_facet` | `OPENLINEAGE_RUN_FACET` |
| `openlineage_run_properties` | `OPENLINEAGE_RUN_PROPERTIES` |
| `openlineage_heartbeat_min_interval_ms` | `OPENLINEAGE_HEARTBEAT_MIN_INTERVAL_MS` |
| `openlineage_producer` | `OPENLINEAGE_PRODUCER` |
| `openlineage_job_name_per_output` | `OPENLINEAGE_JOB_NAME_PER_OUTPUT` |

For example, set `OPENLINEAGE_URL` and `OPENLINEAGE_AUTH_TOKEN` through the process or service
manager environment. Do not put a real token in a job file, repository file, command history, or
logs.

## Dataset names

Supported connector dataset identities use these canonical forms. For multi-table sources and sinks,
each configured table is represented separately.

| Connector | Namespace | Name |
| --- | --- | --- |
| Paimon | `paimon://<catalog_name>/<database>` | `<table>` |
| Doris | `mysql://<fe_host>:<query_port>` | `<database>.<table>` |
| JDBC | `<scheme>://<host>:<port>` | `<database>.<table>` |

For any connector handled by the JDBC extractor, `base-url` is a fallback for `url` when it contains a JDBC URL.
MySQL-CDC sources resolve `url` (or its `base-url` fallback) and expand each fully qualified
`table-names` entry into a dataset using the JDBC naming form. `database-names` filters the
subscription and does not qualify or rewrite the listed table names.

For Paimon, `<catalog_name>` comes from the connector's `catalog_name` option and the dataset name is
the table name only, not `database.table`. Set `catalog_name` explicitly to keep the namespace stable
across jobs; when it is omitted, no Paimon dataset is emitted. For Doris, `fenodes` normally contains the HTTP Stream Load port; the
lineage namespace uses the Doris query port instead. The generic `default.default.default` table path
is not emitted.

A sink that routes rows with a template, such as `table = "${table_name}"`, produces no dataset
either. The template is substituted per row at write time, so it never names a real table, and
emitting it verbatim would collapse every template-routed job onto one shared node in the graph. A
name that merely contains a dollar sign, such as `orders$archive`, is a normal identifier and is
still emitted.

## Run facet properties

Besides the properties configured through `openlineage_run_properties`, the run facet carries an
`engine` property naming the execution engine that reported the run. Zeta adds the identifiers
described in the Zeta section below. Flink identifiers are added by
[PR #12210](https://github.com/apache/seatunnel/pull/12210).

## Zeta

### Zeta cluster configuration

Zeta reads cluster-level values from `seatunnel.yaml`:

```yaml
seatunnel:
  engine:
    openlineage:
      enabled: true
      transport: http
      url: http://lineage.example/api/lineage
      namespace: seatunnel
      timeout_ms: 10000
      retry_times: 3
      run_facet: seatunnel_properties
      heartbeat_min_interval_ms: 3600000
      producer: https://seatunnel.apache.org/<version>
```

The cluster-level `auth_token` value is supported, but should be supplied through the cluster's
secret-management mechanism. It must not be copied into a job `env` block.

### Events reported by Zeta

Zeta emits `START` when a job enters `RUNNING`, then emits `COMPLETE`, `ABORT`, or `FAIL` for the
corresponding terminal state. `SAVEPOINT_DONE` is represented as `COMPLETE`, while `UNKNOWABLE` is
represented as `FAIL`. The run facet carries a `sink_action` property in addition to `engine`.

Zeta reads terminal output metrics from historical job metrics, preferring committed counters and
falling back to attempted write counters when no positive committed counter is available. The event
records which of the two was used, so a consumer is never told that attempted rows are committed
ones.

Counters are read from the sink’s resolved write tables, and are only used when those tables
belong to one sink action. Job-wide counters are a fallback only for a job with a single sink.
A sink with multiple lineage outputs, overlapping sink tables, or no attributable counters omits
statistics rather than copying the job total to each output. `FAIL` and `ABORT` carry no output
statistics.

A job that has not finished reports periodic heartbeat events, so a receiver does not mistake a
still-running job for one whose producer died. Zeta emits them from its checkpoint completion
callback, so a Zeta job with checkpointing disabled has no heartbeat. They are throttled by
`openlineage_heartbeat_min_interval_ms`, and setting it to `0` stops them. A run that does stop
reporting is subject to the receiver's abandoned-run timeout, and the state inferred that way is
replaced by a terminal event arriving later.
