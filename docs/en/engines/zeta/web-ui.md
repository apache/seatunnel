# Web UI

## Start Here

Use [REST API and Web UI](./rest-api-and-web-ui.md) as the main operations entry point. That page explains when to enable the HTTP service, which REST API pages to read next, and how Web UI fits into day-to-day operations.

This page focuses on the Web UI screens themselves and the current capability boundary of the built-in console.

## Access

Before accessing Web UI, enable the SeaTunnel Engine HTTP service in `seatunnel.yaml`:

```yaml
seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
```

Then visit:

```text
http://<host>:8080/#/overview
```

If `context-path` is configured, include it before the hash route:

```text
http://<host>:8080/<context-path>/#/overview
```

The route lives in the URL fragment, so it normally stays on the client. Some clients percent-encode
the whole URL instead and send the fragment as part of the path - Safari does that when it
re-requests a hash route, as do chat clients, wiki pages, and markdown previews - which turns
`/#/overview` into `/%23/overview`. SeaTunnel answers such a `GET` or `HEAD` request with `302` and
`Location: <context-path>/#<route>`, so the Web UI still loads. A path without a fragment is a REST
API path instead: `GET /overview` returns cluster JSON, not the UI.

The redirect is built from the configured `context-path`, so set `context-path` when the Web UI is
exposed under a prefix. A prefix that a reverse proxy strips before forwarding the request is not
part of the redirect target.

## Overview

The Web UI of Apache SeaTunnel is a visual inspection console for SeaTunnel Engine. It helps operators view cluster overview data, running and finished jobs, job detail pages, logs, realtime DAG metrics, and the status of worker and master nodes.

The Web UI combines visual inspection with common operational actions. It supports job submission and restore flows, plus confirmed cancel, stop, and savepoint controls for running jobs. Use the REST API or CLI for automation and workflows not exposed by the UI.

**Access control.** The state-changing controls (submit, restore, stop, savepoint, cancel, worker tag updates) call the same REST endpoints as the CLI and are protected only by the REST authentication configured on the node. The packaged `config/seatunnel.yaml` enables HTTP without authentication, so anyone who can reach the REST port can trigger these actions from a browser. Enable `enable-basic-auth` and HTTPS (optionally with client certificates) as described in [Security](./security.md) before exposing the Web UI beyond a trusted network.
![overview.png](../../../images/ui/overview.png)

## Capability Summary

| UI area    | Current capability                                                                                                                                                 |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Overview   | View cluster version, slot usage, worker count, and job counts                                                                                                     |
| Jobs       | Submit jobs from configuration text or uploaded files, restore jobs from checkpoint or savepoint state, view running and finished jobs, paginate job lists, and open job details |
| Job Detail | View DAG, job metrics, exception text, job configuration, checkpoint overview and history, logs, and realtime observability data                                   |
| Monitoring | Refresh live job, slot, and node metrics; browse connector OptionRule metadata and HTTP service status                                                            |
| Workers    | View worker-node system monitoring information and update tags on the current node                                                                                 |
| Master     | View master-node system monitoring information                                                                                                                     |

## Jobs

### Submit Jobs

The Jobs page shows the running and finished job lists by default. Select **Submit Job** to open the submission panel without leaving the page. Users can paste JSON, HOCON, or SQL job configuration text, or upload a `.json`, `.conf`, `.config`, or `.sql` configuration file.

The same panel can restore a job from checkpoint or savepoint state by selecting a restore mode and entering the source job ID. It sends the explicit REST parameters `restoreMode=CHECKPOINT|SAVEPOINT` and `restoreSourceJobId=<existing-job-id>`, so the submitted configuration still needs to match the job being restored. The Web UI does not send a destination job ID for checkpoint restore, so the engine creates a new job ID; savepoint restore retains the source job ID.

### Running Jobs

The "Running Jobs" section lists SeaTunnel jobs that are currently in execution. Users can view job ID, job name, creation time, status, and open a detail page for a specific job.

The list refreshes periodically and supports pagination. The Action column provides `View`, `Stop`, `Savepoint`, and `Cancel` controls. `Stop` sends a graceful stop request without savepoint, `Savepoint` stops the job through savepoint, and `Cancel` sends a forced stop request for exceptional situations. All state-changing actions require confirmation and show status feedback in the page.

### Job Detail

The Job Detail page contains five main tabs:

- **Overview**: shows the job DAG, source and sink throughput metrics, flush-signal metrics, and realtime vertex or edge metrics when observability is enabled.
- **Exception**: shows the job error message when the job has failed or reported an exception.
- **Configuration**: shows the runtime job configuration exposed by the engine.
- **Checkpoints**: shows checkpoint counts, latest completed checkpoint, latest savepoint, and recent checkpoint history. It offers separate checkpoint and savepoint restore actions only when every pipeline has a corresponding restorable state. These actions remain disabled until the source job reaches an end state (`FINISHED`, `FAILED`, `CANCELED`, or `SAVEPOINT_DONE`); the engine checks the status again when the restore is submitted. An enabled action opens the submit panel with the source job ID and restore mode prefilled.
- **Log**: shows job log files returned by the engine log API.

If the engine still sees the source job as active when a restore is submitted, it returns HTTP `400` with `restoreSourceJobId=<id> is still <STATUS>; stop or cancel the source job before restoring from its checkpoint state`. The submit panel shows this message. If the source job has ended but its checkpoint state was cleaned up, the submit panel instead shows the engine's `No checkpoint found` error.

#### Realtime Observability

On the Job Detail page, the DAG view can display realtime metrics for the recent window (3 minutes by default, up to 10 minutes):

- **Vertex busyness**: busy and idle ratios for Source, Transform, and Sink vertices.
- **Edge downstream wait ratio**: when the job inserts queues at async boundaries or before Sink IO, edges are colored and thickened by downstream wait ratio and queue fill ratio.
- **Interaction**: click a vertex or edge to open the detail drawer and view realtime curves and key fields.
- **Pinned live chart**: pin one or more numeric metrics from the drawer so live charts remain visible on Overview after the drawer closes. Series are split by unit (ratio, duration, records) so mixed scales stay readable; same-unit metrics overlay for comparison. See [Live Metrics Chart](live-metrics-chart.md) for pin lifecycle, the 6-series limit, and shared polling cost.

This capability requires the job to enable `env.engine.observability` or configure an option that auto-enables it, such as `async_boundaries` or `split_sink_io`. See [Realtime Observability](realtime-observability.md) for configuration and metric semantics.

For the runtime graph design boundary and large-DAG fallback rules, see [Runtime Execution Graph](runtime-execution-graph.md).

### Finished Jobs

The "Finished Jobs" section displays jobs that have reached a terminal state, such as finished, failed, cancelled, or savepoint done. Users can review historical records and open the detail page to inspect configuration, exception text, metrics retained by the engine, and logs.

![finished.png](../../../images/ui/finished.png)

## Workers

### Workers Information

The "Workers" section displays system monitoring information for worker nodes. Use it to inspect worker address, resource status, and runtime health signals exposed by the engine.

The table shows process CPU, heap used/max, physical memory, GC counts, threads,
and slots. **Details** opens all system monitoring fields and the worker's
resource-manager snapshot: available/total CPU and heap resources, heartbeat
CPU/memory usage, tags, and running job count.

The worker table scrolls horizontally on narrow screens. The Details column
scrolls with the data instead of covering it, and long slot descriptions wrap
within their column. The existing sidebar collapse control remains available.

- Fixed-slot workers show used/total and free slots. Dynamic-slot workers show
  only used slots and an explicit dynamic label: tracked slots are not capacity.
- Missing values are shown as `—`, not zero. Monitoring-only and resource-only
  workers remain visible; an unavailable endpoint displays a warning and clears
  its old values. An unavailable resource snapshot is not an empty cluster.
- The page refreshes 30 seconds after the previous requests finish, with at most
  one refresh in flight. **Refresh** requests an immediate update. Polling pauses
  while the browser tab is hidden and refreshes when it becomes visible again.
  An already-running refresh is allowed to finish before a new one starts.
  Leaving the page stops polling. The table paginates locally; each Workers
  refresh sends two HTTP requests from the browser. On the server, the monitoring
  endpoint dispatches one RPC per cluster member concurrently, so its fan-out
  is O(n) for n members, not constant-cost. Responses are collected against one
  shared deadline (`seatunnel.engine.health-metrics-timeout-seconds`, 3 seconds
  by default); members that miss it are reported with a `timeout` error marker.
  The browser's 6-second timeout does not cancel server-side operations. This
  UI change does not alter backend RPC or timeout behavior.
- Monitoring and resource-manager values are separate samples. **Resource
  response time** is when the master built the resource response, not when a
  worker last sent a heartbeat. It cannot establish heartbeat freshness.

This is a read-only view using the existing monitoring and
[`/resource/workers`](./rest-api-v2.md) endpoints. Task-to-worker drill-down and
historical metrics are not included. The Master page shows monitoring details
only and does not request worker resource data.

The screenshots below show the actual UI with deterministic Cypress REST fixtures,
not a live cluster. The table includes a fixed-slot worker and a dynamic-slot worker;
missing measurements remain unavailable rather than appearing as zero.

![Workers table with fixture data](../../../images/ui/workers.png)

![Worker details with fixture data](../../../images/ui/workers-details.png)

On a narrow screen, collapse the sidebar and scroll the table horizontally to
inspect the slot summary or reach Details.

![Narrow Workers table with fixture data](../../../images/ui/workers-narrow.png)

The Workers page can also update the tags of the local worker, meaning the member that served the
current Web UI request. That row is marked **Local** in the Tags column; click **Select** to load its
tags into the **Worker Tags** panel above the table, edit one `key=value` tag per line, and use
**Update Tags** or **Clear Tags**, both behind a confirmation. The panel calls
`/update-local-member-tags` with that member's UUID, so the request
is rejected unless the Web UI is served by the member being updated. Remote workers are shown for
inspection only; open the target node's own Web UI address to change its tags.

Updating replaces the entire tag map. Refresh before editing: changes made by another operator
since selecting the worker may be overwritten. Tags are visible through the system-monitoring API,
so use only non-secret scheduling metadata.

**Limitation:** if the Web UI is reached through a load balancer or reverse proxy that fronts
several masters, only the member that happens to serve the request is editable, and tag updates for
every other member are rejected. Reach the target member directly when editing tags.

## Monitoring

**Live Metrics** loads a snapshot on entry and on **Refresh metrics**. It lists the active master,
nodes that reported metrics, running and pending jobs, fixed-slot usage, and dynamic slots in use.
The node table shows process CPU, JVM heap, slots, pending invocations, the Hazelcast operation
queue, and JVM threads. Dynamic slots are not included in fixed capacity.

The snapshot reads `/overview`, `/system-monitoring-information`, and `/resource/workers`.
Responses are sampled separately. An unavailable response or timed-out node is shown as unavailable
instead of zero. The page does not poll in the background or retain metric history.

**Diagnostics** retains the read-only operational helpers:

- Connector OptionRule metadata lookup for `source`, `sink`, and `transform` plugins, including required options, optional options, condition rules, and value constraints.
- Safe HTTP service status, including HTTP, HTTPS, context path, dynamic port, basic authentication, and mutual TLS flags.

Sensitive values such as passwords, tokens, certificate paths, and key-store credentials are not displayed.

## Master

### Master Information

The "Master" section displays system monitoring information for master nodes. Use it to inspect the current master-side runtime state and resource signals exposed by the engine.

![master.png](../../../images/ui/master.png)

## Next Steps

- [REST API and Web UI](./rest-api-and-web-ui.md)
- [REST API V2](./rest-api-v2.md)
- [Runtime Execution Graph](./runtime-execution-graph.md)
- [Live Metrics Chart](./live-metrics-chart.md)
- [Job Lifecycle API](./rest-api-job-lifecycle.md)
- [Security](./security.md)
