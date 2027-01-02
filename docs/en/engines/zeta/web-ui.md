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

For example, with `context-path: /console`, open the Web UI at:

```text
http://<host>:8080/console/#/overview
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
| Monitoring | Inspect live node and slot metrics, filter by role, and update tags on the current Worker                                                                        |
| Theme      | Switch between light and dark mode                                                                                                                                |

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
- **Pinned live chart**: pin one or more numeric metrics from the drawer so live charts remain visible on Overview after the drawer closes. Series are split by unit (delay, offsets, ratio, duration, records) so mixed scales stay readable; same-unit metrics overlay for comparison. See [Live Metrics Chart](live-metrics-chart.md) for pin lifecycle, the 6-series limit, and shared polling cost.

#### Source Lag and Path Diagnosis

When a running streaming job reports source lag metrics (such as CDC `CDCRecordEmitDelay` / `CDCRecordFetchDelay` or additive `cdcProgress` snapshots), **Job Detail → Overview** displays a latest-snapshot **Source Lag** strip above the DAG without requiring users to pin a chart or open a drawer:

- **Metric semantics and unit separation**: each source shows its identity, metric meaning (`Event-to-emit delay` in seconds, `Event-to-fetch delay` when supported, or `Partition offset lag` in `offsets`), sample time, freshness (`Fresh`, `Stale`, or `Unavailable`), and a client-side session trend (`Session Δ`) accumulated from the shared Overview poll. Sources with different units stay separate, and missing or stale readings are rendered as `—` rather than a measured `0`.
- **Path focus and shared downstream vertices**: selecting a source highlights its downstream DAG path and dims unrelated branches so a busy sink on another branch does not pollute the diagnosis. When multiple sources converge on a shared downstream vertex, pressure on that vertex is explicitly labeled **Shared**.
- **Diagnostic boundaries**:
  - High downstream wait or queue saturation along the focused path flags the affected downstream vertex as a likely bottleneck.
  - Fetch-side source lag is diagnosed only when downstream pressure is low **and** the connector supplies a fresh `event-to-fetch` measurement with defined timestamp semantics.
  - If only `event-to-emit` lag is exposed, or if lag/pressure samples are missing or stale, Overview still displays the lag reading and leaves the cause **undetermined**.
- **One-click drill-down**: use **Pin path metrics** to add the focused path's lag and pressure series to the existing Pinned live metrics board, or **Inspect details** to open the vertex detail drawer.

This capability requires the job to enable `env.engine.observability` or configure an option that auto-enables it, such as `async_boundaries` or `split_sink_io`. See [Realtime Observability](realtime-observability.md) for configuration and metric semantics.

For the runtime graph design boundary and large-DAG fallback rules, see [Runtime Execution Graph](runtime-execution-graph.md).

### Finished Jobs

The "Finished Jobs" section displays jobs that have reached a terminal state, such as finished, failed, cancelled, or savepoint done. Users can review historical records and open the detail page to inspect configuration, exception text, metrics retained by the engine, and logs.

![finished.png](../../../images/ui/finished.png)

## Monitoring

The Monitoring page is the single entry for node health. Its summary shows the active master,
reporting coverage, the highest reported JVM heap use, and the largest pending-call count.
Cluster and job totals remain on Overview. Use the role filter, address/tag search, and sortable
CPU, heap and backlog columns to find a node. Old `#/managers/workers` and `#/managers/master`
links redirect to the corresponding filter without opening a separate page.

- A member that is both the active master and a registered worker appears once with both roles.
  Worker membership comes from the resource snapshot. A member with no known role is still
  visible in **All**; it is not assumed to be a worker.
- **Details** preserves the JVM metrics (including physical memory, GC and threads), the complete
  raw health report, and the Worker resource snapshot, including tags, heartbeat utilization and
  running job count. Fixed slots show used/total and free slots; dynamic slots show only used slots.
- Each refresh reads `/system-monitoring-information` and `/resource/workers` once.
  Filtering, sorting, and local pagination do not request another snapshot. The page fetches on
  entry and on **Refresh**. Opening the Master or Worker view directly, including through an
  old manager bookmark, enables 30-second polling by default. The All view starts with polling off.
  Changing filters keeps your choice. Polling pauses while the tab is hidden or node details are
  open. Only one refresh runs at a time. Leaving the page stops polling.
- The two endpoints are independent. Unavailable values are shown as `—`, not zero; a timed-out
  node can still have current Worker resource data. Resource response time is not the time of
  the last heartbeat. The monitoring endpoint still dispatches one RPC per member under its
  existing shared deadline. The UI does not retain metric history.
- If Worker resources are unavailable, **View all reporting nodes** shows members with health
  metrics from the current snapshot without guessing which ones are Workers or fetching again.
  Use **Show all nodes** to include members that did not report.

Only the Worker serving this Web UI connection can edit tags. In its **Details** drawer, select
**Edit Tags**, then confirm **Update Tags** or **Clear Tags**. The request carries the member UUID
to `/update-local-member-tags`, so another member cannot apply it. For a remote Worker, open its
own Web UI directly. Updates replace the entire tag map; refresh before editing, and keep secrets
out of tags.

Connector configuration rules and HTTP service status are available via the
[REST API](./rest-api-v2.md), not the Monitoring page.

## Light and Dark Mode

The Web UI has a light and a dark mode. The sun/moon button in the header, next to the language selector, switches between them. It is a toggle button: its accessible name is "Dark mode" (localized with the interface language) and its pressed state tells screen readers whether dark mode is on.

The choice is remembered in the browser (`localStorage`) and applies after a reload. The default is light mode. The theme applies to the overview, jobs, job detail, and monitoring pages, including the job graph and the metrics panels.

## Next Steps

- [REST API and Web UI](./rest-api-and-web-ui.md)
- [REST API V2](./rest-api-v2.md)
- [Runtime Execution Graph](./runtime-execution-graph.md)
- [Live Metrics Chart](./live-metrics-chart.md)
- [Job Lifecycle API](./rest-api-job-lifecycle.md)
- [Security](./security.md)
