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

The Web UI does not submit jobs or provide lifecycle control actions such as cancel, stop, savepoint, or restore. Use the REST API or CLI when you need those operations.
![overview.png](../../../images/ui/overview.png)

## Capability Summary

| UI area | Current capability |
|---------|--------------------|
| Overview | View cluster version, slot usage, worker count, and job counts |
| Jobs | View running and finished jobs, paginate job lists, and open job details |
| Job Detail | View DAG, job metrics, exception text, job configuration, logs, and realtime observability data |
| Workers | View worker-node system monitoring information |
| Master | View master-node system monitoring information |
| Branding | Optional logo, name, colours and font from `config/branding/` (off by default) |
| Theme | Switch between light and dark mode |

## Jobs

### Running Jobs

The "Running Jobs" section lists SeaTunnel jobs that are currently in execution. Users can view job ID, job name, creation time, status, and open a detail page for a specific job.

The list refreshes periodically and supports pagination.

![running.png](../../../images/ui/running.png)
![detail.png](../../../images/ui/detail.png)

### Job Detail

The Job Detail page contains four main tabs:

- **Overview**: shows the job DAG, source and sink throughput metrics, flush-signal metrics, and realtime vertex or edge metrics when observability is enabled.
- **Exception**: shows the job error message when the job has failed or reported an exception.
- **Configuration**: shows the runtime job configuration exposed by the engine.
- **Log**: shows job log files returned by the engine log API.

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

## Master

### Master Information

The "Master" section displays system monitoring information for master nodes. Use it to inspect the current master-side runtime state and resource signals exposed by the engine.

![master.png](../../../images/ui/master.png)

## Branding

Optionally, the Web UI can show your own application name, logo, tab icon, colours and font instead of the Apache SeaTunnel defaults, without rebuilding it. This is off by default: without the files described below the Web UI keeps the official Apache SeaTunnel name and logo. A deployment customized this way is a downstream product and is not endorsed by the Apache Software Foundation.

The engine serves the folder `<seatunnel.home>/config/branding/` at `/branding/`; the Web UI reads `branding.json` from it. Put the file and the images it refers to in that folder:

```text
config/
  seatunnel.yaml
  branding/
    branding.json
    acme-logo.svg
```

```json
{
  "token": {
    "brandAppName": "Acme Data Platform",
    "brandLogoUrl": "acme-logo.svg",
    "brandLogoAlt": "Acme",
    "brandLogoHeight": "36px",
    "brandLogoMargin": "14px 0",
    "brandLogoHref": "./",
    "brandFaviconUrl": "acme-logo.svg",
    "colorPrimary": "#2f6fed",
    "fontFamily": "Helvetica, Arial, sans-serif"
  }
}
```

The keys follow the theme tokens used by Apache Superset (`THEME_DEFAULT`). Keys that are not listed here are ignored.

| Key | Description |
|-----|-------------|
| `brandAppName` | Name shown in the header and as the browser tab title. |
| `brandLogoUrl` | Header logo: a file name or relative path inside `config/branding/`, an absolute path, an `http(s)://` URL, or an image `data:` URI (PNG, JPEG, GIF, WebP, SVG or ICO). |
| `brandLogoAlt` | Alternative text of the logo. |
| `brandLogoHeight`, `brandLogoMargin` | CSS height and margin of the logo, for example `36px` and `14px 0`. A custom logo is never larger than 3 rem high and 12 rem wide, so a large image cannot overflow the header; without `brandLogoHeight` it is scaled down to fit. The header keeps its own left gap. |
| `brandLogoHref` | Link opened when the logo is clicked. Use `./` to go to the Web UI home: a relative link stays inside the UI even when the engine is served below a context path such as `/console`, whereas `/` would leave it. Use an `https://` URL for an external site. |
| `brandFaviconUrl` | Browser tab icon. Same forms as `brandLogoUrl`. |
| `colorPrimary` | Primary colour, also used for the header. Hex (`#rgb`, `#rrggbb`, `#rrggbbaa`) or `rgb()` / `rgba()`. |
| `colorInfo`, `colorSuccess`, `colorWarning`, `colorError` | Status colours, same formats. |
| `fontUrls` | List of `http(s)` font stylesheet URLs to load. |
| `fontFamily` | CSS font family: letters, digits, spaces, commas, quotes and hyphens. |

Notes:

- The whole file is checked before anything is applied. If one supported key is invalid, for example `fontUrls` is not a list of URLs, nothing from `branding.json` is used, the default look stays, and the reason is written to the browser console.
- Without a `config/branding/` folder or a `branding.json`, the Web UI keeps its default look.
- While custom branding is active, the Web UI footer always shows "Powered by Apache SeaTunnel", linking to <https://seatunnel.apache.org/>, so users can still identify the underlying project. It cannot be turned off.
- The branding files are served without caching. Edit them and reload the page; no engine restart is needed. Creating the `config/branding/` folder for the first time also works without a restart.
- Only `branding.json` and image files (PNG, JPEG, GIF, WebP, ICO, SVG, also in sub folders) are served from `config/branding/`. Anything else, such as HTML or scripts, hidden files, other JSON files and directory listings, answers 404, and other files in `config/` cannot be reached. Responses carry `X-Content-Type-Options: nosniff` and a restrictive `Content-Security-Policy`, so an image opened directly cannot run scripts.
- The route honours the configured `context-path`, and when [basic authentication](./security.md) is enabled the branding files are protected by it like the rest of the Web UI.
- A logo, icon or font given as an external URL is loaded by each user's browser, so it needs internet access from the browser. Files in `config/branding/` do not.

## Light and Dark Mode

The Web UI has a light and a dark mode. The sun/moon button in the header, next to the language selector, switches between them. It is a toggle button: its accessible name is "Dark mode" (localized with the interface language) and its pressed state tells screen readers whether dark mode is on.

The choice is remembered in the browser (`localStorage`) and applies after a reload. The default is light mode. The theme applies to the overview, jobs, job detail, workers and master pages, including the job graph and the metrics panels.

## Next Steps

- [REST API and Web UI](./rest-api-and-web-ui.md)
- [REST API V2](./rest-api-v2.md)
- [Runtime Execution Graph](./runtime-execution-graph.md)
- [Live Metrics Chart](./live-metrics-chart.md)
- [Job Lifecycle API](./rest-api-job-lifecycle.md)
- [Security](./security.md)
