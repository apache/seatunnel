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

Flink reporting stays off unless that job `env` block explicitly sets `openlineage_enabled = true`. The accepted aliases are the dotted form `openlineage.enabled` and a nested `openlineage { enabled = true }` map. Process environment `OPENLINEAGE_ENABLED=true` and cluster `openlineage.enabled: true` cannot enable a Flink job that did not opt in. After the job opts in, the remaining options still follow the shared precedence below.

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
`engine` property naming the execution engine that reported the run. Flink adds the identifiers
described in the Flink section below. Zeta identifiers are added by
[PR #12209](https://github.com/apache/seatunnel/pull/12209).

## Flink

### Flink cluster configuration

Flink reads cluster-level values with the `openlineage.` prefix. For Flink 1.20 and later, use
`config.yaml`; the legacy `flink-conf.yaml` name is also supported:

```yaml
openlineage.enabled: true
openlineage.transport: http
openlineage.url: http://lineage.example/api/lineage
openlineage.namespace: seatunnel
openlineage.timeout_ms: 10000
openlineage.retry_times: 3
openlineage.run_facet: seatunnel_properties
openlineage.heartbeat_min_interval_ms: 3600000
openlineage.producer: https://seatunnel.apache.org/<version>
openlineage.auth_token: <placeholder-not-a-real-token>
```

`openlineage.auth_token` above is a placeholder, not a credential. Do not paste a real token into this example or into these docs. A real token comes from the `OPENLINEAGE_AUTH_TOKEN` environment variable or from cluster configuration, and must not be placed in the job `env {}` block.

### Installing the lineage artifact on the cluster

The JobManager loads the status hook from one deployable artifact. Its Maven coordinates, including
the `shaded` classifier, are:

```xml
<dependency>
    <groupId>org.apache.seatunnel</groupId>
    <artifactId>seatunnel-lineage-flink</artifactId>
    <version>3.1.0-SNAPSHOT</version>
    <classifier>shaded</classifier>
</dependency>
```

Replace `3.1.0-SNAPSHOT` with the SeaTunnel version you run. Build that classifier from a SeaTunnel
checkout:

```shell
./mvnw -pl seatunnel-lineage-flink -am package -DskipTests
```

The command writes:

```text
seatunnel-lineage-flink/target/seatunnel-lineage-flink-<version>-shaded.jar
```

Copy that file into the JobManager's `$FLINK_HOME/lib` directory and restart the JobManager, because a
Flink class path is fixed at startup. Deploy exactly one copy, and remove the previous version when
upgrading: two versions in `lib/` leave the effective class path order undefined.

The artifact relocates Jackson, the OpenLineage model, Apache HttpClient, and the commons-logging
bridge under `org.apache.seatunnel.lineage.shaded`. That matters because `lib/` is on the parent
class loader, so anything placed there is visible to every job running on that cluster; relocation
keeps this artifact from changing which Jackson those jobs see. Do not substitute the SeaTunnel
starter jar, which carries the same libraries unrelocated.

Keep the same cluster configuration in both configuration-file layouts when an installation supports
both Flink 1.20+ and legacy deployments.

**A job with lineage enabled fails to submit when the artifact is not installed.** This is
deliberate — a job that silently loses its lineage is worse than one that refuses to start — and
the submission error names the missing class and how to resolve it. To submit without installing
it, set `openlineage_enabled=false`.

### Events reported by Flink

Flink registers the status hook only when the runtime exposes the required API. Flink lineage
support requires Flink 1.16 or later, which in the SeaTunnel starters means the Flink 1.20 path;
the Flink 1.13 and 1.15 starters do not register this hook and run the job unchanged.

An attached successful job (`flink run` without `-d`) sends exactly one `COMPLETE` from the
submitting client. That `COMPLETE` includes `outputStatistics` only when every sink write can be
attributed to the single output dataset and Flink exposes `SinkWriteCount` and/or `SinkWriteBytes`.
A Console sink, a failed extractor, or a second table means those job-wide counters stay off the
event, even if only one lineage dataset was extracted. A detached job (`flink run -d`) still
receives exactly one `COMPLETE` from the JobManager status hook, without statistics, because no
client remains to read accumulators. The JobManager hook does not send `COMPLETE` for an attached
job, so the two sides cannot both close the same run.

If an attached client stays alive but cannot read the execution result, and the job is already
`FINISHED`, the client still sends that single `COMPLETE` without statistics. If the client process
dies before it can send `COMPLETE`, the JobManager hook still does not send a fallback event: the
hook sees only the job ID, not whether the client already closed the run, so a server `COMPLETE`
could duplicate the client's terminal event. That remaining open-run case is accepted to keep
exactly one terminal event.

The client resolves `START`, attached `COMPLETE`, and `FAIL` for a submission that never starts,
from its own configuration directory and environment. The JobManager resolves `RUNNING`, detached
`COMPLETE`, `FAIL` and `ABORT` again from its own configuration directory and environment. Set the
receiver URL on both processes. When the receiver requires a token, set that token on both as well;
it is not written into the submitted job.

Token protection is not a cluster-level kill switch. After a Flink job has explicitly enabled
reporting, the JobManager still resolves the remaining non-sensitive fields with the existing
precedence of job `env {}`, then process environment, then cluster configuration, so a job can
still override the target URL. Enablement itself is not taken from the process environment or
cluster configuration. No cluster-side setting is added that a job cannot override for those
remaining fields.

`FAIL` and `ABORT` come from the status hook, except for a job that never started: a submission
that fails — no available slots, a rejected credential, a JobManager that cannot load the status
hook, or a local executor that rejects detached submission — is reported as `FAIL` by the client,
because no hook runs for a job the cluster never created. The client emits that `FAIL` from
`onJobSubmitted` when Flink reports the failure as a completed submission future, and from the
starter catch path when the executor throws before that callback.

Job-wide Flink accumulators are copied onto `outputStatistics` only when every sink resolved to
that single output dataset. A job with several outputs, or with a sink that produced no dataset,
omits those counters rather than writing the job totals onto the reported table. Detached results
do not expose accumulators, so detached `COMPLETE` events omit `outputStatistics`.

The run facet carries a `flink_job_id` property in addition to `engine`. The run ID is derived
before submission, when no Flink job ID exists yet, so `flink_job_id` is what ties a lineage run
back to the job shown in the Flink UI and REST API.

A job that has not finished reports periodic heartbeat events, so a receiver does not mistake a
still-running job for one whose producer died. Flink emits them from a scheduled task on the
JobManager and therefore does not depend on checkpointing. They are throttled by
`openlineage_heartbeat_min_interval_ms`, and setting it to `0` stops them.
