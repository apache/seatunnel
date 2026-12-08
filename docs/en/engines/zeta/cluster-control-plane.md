<!--
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    (the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
-->

# Cluster Control Plane

SeaTunnel Engine keeps cluster metadata on a control plane. Two backends exist:

- `raft` — the embedded quorum control plane and the default. Controllers replicate a typed
  metadata log with Apache Ratis, workers register with heartbeats and leases that can fence a
  stale process, and nodes talk over the engine gRPC protocol.
- `hazelcast` — the existing Hazelcast-backed control plane. It reads `hazelcast*.yaml`, keeps the
  member view, and does not persist authoritative metadata. It must be selected explicitly.

Select the backend in `seatunnel.yaml`:

```yaml
seatunnel:
  engine:
    cluster:
      backend: raft
```

The packaged `seatunnel.yaml` contains a single-controller `raft` configuration, so a fresh
installation starts on the quorum plane without extra setup. Set `backend: hazelcast` to keep the
Hazelcast plane, for example when upgrading an existing cluster or when deploying on Kubernetes.

## Current availability

`backend: raft` runs the quorum plane in its own processes: controllers replicate metadata, elect
the coordinator and fence stale workers, while workers start no Hazelcast member. A job submitted
by the engine client can be deployed, run and finish on this control plane, including
member-directed task traffic and the metrics a pipeline still pulls while it cleans up.

REST v2 is served on both control planes with the same paths and response bodies. On the quorum
plane the leader answers coordinator-bound requests; a follower proxies them to the leader's REST
port, which it discovers over the coordinator RPC surface, so a dynamic REST port works. Node-local
endpoints such as logs, thread dumps, logger levels and local metrics are answered by the
controller or worker the client called. The cluster-wide log listing (`/logs`) is answered by the
leader and fans out to every member whose REST port can be resolved: controllers and workers each
bind their own listener and answer the node-local port lookup, so a worker's logs are included no
matter which node served the request. Reading a single log file (`/logs/<file>`) stays on the node
the client called. In a single process that runs both a controller and a worker
(`master_and_worker`, the packaged default), the controller keeps the configured REST port and the
worker binds the next free port in the configured range, because two listeners cannot share one
port; peers still reach the worker through the port lookup.

The following remain Hazelcast-only:

- REST v1 (deprecated and disabled by default) is not provided.
- Kubernetes deployment and hybrid clusters are out of scope for the quorum plane; the packaged
  Kubernetes configuration sets `backend: hazelcast`.
- Worker tags (`/update-tags`) are not supported; the endpoint reports an actionable error.
- The cluster health fan-out (`/system-monitoring`) is not collected on the quorum plane yet;
  `/metrics` on a node still returns that node's local samples.
- A Hazelcast member refuses to start when `cluster.backend` is `raft`, so a node cannot silently
  run a second, unreplicated control plane.

Dynamic connector jar upload works on this control plane. With
`connector-jar-storage.enable`, an engine client sends the jar to the coordinator; the coordinator
stores it under `connector-jar-storage-path` and sends the same identity to every registered
worker over the engine RPC transport before the upload returns. A shared store counts references
the same way it does on the Hazelcast plane. The identifier carries the coordinator's absolute
path, so give the controller and the workers the same `connector-jar-storage-path` (or the same
`SEATUNNEL_HOME`) and make it writable on every node.

## Quorum settings

The rest of the section describes the quorum plane and is ignored by `hazelcast`:

```yaml
seatunnel:
  engine:
    cluster:
      backend: raft
      name: seatunnel
      node-id: "1"
      controller:
        voters: ["1@host1:5803", "2@host2:5803", "3@host3:5803"]
        metadata-dir: /data/seatunnel/metadata
        coordinator-eligible: true
        election-timeout: 5s
        rpc-port: 5804
      worker:
        heartbeat-interval: 5s
        lease-timeout: 60s
        rpc-failure-threshold: 2
        host: host1
        rpc-port: 5805
```

| Key | Default | Meaning |
| --- | --- | --- |
| `cluster.backend` | `raft` | Control plane backend, `raft` or `hazelcast`. |
| `cluster.name` | `seatunnel` | Cluster name. Nodes with different names never join. |
| `cluster.node-id` | none | This node's id in `controller.voters`. Required for a controller role. |
| `cluster.controller.voters` | none | Voting controllers as `id@host:port`; the port is the Raft transport port. |
| `cluster.controller.metadata-dir` | none | Directory for the metadata log, snapshots and blobs. Required for a controller role. |
| `cluster.controller.coordinator-eligible` | `true` | Whether this controller may be elected leader. |
| `cluster.controller.election-timeout` | `5s` | Election timeout. Durations accept `ms`, `s`, `m`, `h`. |
| `cluster.controller.rpc-port` | `5804` | Engine RPC listener of this controller. It is separate from the Raft port in `voters` and serves worker membership plus the engine RPC surface. |
| `cluster.worker.heartbeat-interval` | `5s` | Worker heartbeat period. |
| `cluster.worker.lease-timeout` | `60s` | Worker lease. A worker isolates itself at 0.8× this value, before the coordinator fences it after the lease plus a safety margin. |
| `cluster.worker.rpc-failure-threshold` | `2` | Consecutive explicit transport rejections after which a worker is fenced without waiting for the lease. |
| `cluster.worker.host` | local host name | Address a worker advertises to the coordinator. When set it is also the interface the worker's engine RPC listener binds; leave it unset to bind every interface and advertise the local host name. |
| `cluster.worker.rpc-port` | `0` | Engine RPC port of a worker. `0` lets the OS pick a free port; the coordinator learns the actual port from the registered address. Set a fixed port when a firewall cannot open a range. |

`controller.voters` accepts a YAML list or a comma-separated string, so the same value can be
supplied by an environment that renders configuration as a single scalar.

While a controller is the ready leader it also evaluates worker leases on a timer. A worker that
misses `worker.lease-timeout` plus the safety margin is fenced in the metadata log, so the next
leader sees the same membership; a controller that loses leadership stops both accepting writes
and evaluating leases. Finished-job history is removed only through a leader-committed record that
names the jobs, so every replica drops exactly the same entries instead of diverging on local
timers.

## Upgrading from the Hazelcast plane

The default changed to `raft` in 5.0.0. An existing cluster that does not declare `backend` and has
no controller voters fails validation instead of silently becoming several single-node quorum
clusters. The error names both ways forward:

- add `cluster.backend: hazelcast` to `seatunnel.yaml` to keep the Hazelcast control plane
  unchanged, or
- translate the Hazelcast members into controller voters with
  `seatunnel-config-convert.sh --input hazelcast.yaml --metadata-dir <dir>` and initialize every
  controller's metadata directory with the same `--cluster-id`.

A fresh single-node installation needs neither step: the packaged `seatunnel.yaml` already lists
`1@localhost:5803` and formats its metadata directory on first start.

## Startup validation

With `backend: raft`, startup fails with an actionable message when:

- `controller.voters` is empty, or two voters share an id or an address;
- a controller node has no `cluster.node-id`, its id is not in `voters`, or it has no
  `controller.metadata-dir`;
- a node with more than one voter runs `master_and_worker`, because a data-plane stall on a
  combined node causes repeated leader elections; run controllers and workers as separate
  processes;
- `worker.heartbeat-interval` or `controller.election-timeout` is not shorter than
  `worker.lease-timeout`.

Starting a Hazelcast member itself is refused when `cluster.backend` is `raft`. The error names the
scripts that start a quorum node, so a misassembled process cannot serve a second control plane.

With `backend: hazelcast` this section is not validated, so an existing configuration that already
has unrelated keys under `cluster` keeps working.

Nodes also check `worker-mode` in the engine RPC handshake. A node that announces a different mode
is rejected with a message naming both modes, so a mixed cluster cannot silently place tasks on the
wrong kind of worker.

## Task-plane transport

Checkpoint acknowledgements, task state reports and schema-change triggers leave a task for the
coordinator. They are reduced to operations whose body is an engine RPC frame, so the execution
context can send that frame through the engine gRPC transport instead of the Hazelcast operation
service. When no transport is configured the same operations keep using the Hazelcast path, and
their serialized form is unchanged.

A quorum worker also reports its metric snapshots and job events to the coordinator over the same
surface, so task progress does not need a Hazelcast event buffer. The coordinator can still pull
the metrics of one task group or job from the worker; the worker answers from the metric contexts
of its tasks with the same compressed payload the Hazelcast control plane returns.

Member-directed operations, such as a source reader registering with its enumerator on another
worker, are routed by the transport as well: they carry the sender address in the frame, so a
reader, sink writer or committer can find its counterpart without the Hazelcast operation service.

A node registers only the RPC surface it serves. Controllers answer coordinator methods; workers
answer the worker-facing task, resource and checkpoint methods. A coordinator-only handler that is
called on a worker, or the reverse, returns a control-plane error naming the node.

## Starting with the cluster role flags

`seatunnel-cluster.sh` keeps its `-r/--role` flags on the quorum control plane; the role selects
which quorum component the process runs and no Hazelcast member is started:

| Role | Component |
| --- | --- |
| `master` | One controller: metadata replication and job coordination only. |
| `worker` | One data-plane worker. |
| `master_and_worker` | Controller and worker in one process, for a single-controller installation. |

```bash
./bin/seatunnel-cluster.sh -r master
./bin/seatunnel-cluster.sh -r worker
```

A multi-controller cluster must run `master` and `worker` as separate processes; a combined node
with more than one voter is refused at startup. Local mode (`-m local`) always keeps its in-process
Hazelcast member, even when the Raft backend is selected. The dedicated
`seatunnel-quorum-controller.sh` and `seatunnel-quorum-worker.sh` launchers start the same
components directly.

## Running a controller process

A quorum controller runs as its own process: it replicates metadata, elects the coordinator and
fences stale workers, but never executes data-plane tasks.

```bash
./bin/seatunnel-quorum-controller.sh
SEATUNNEL_CONFIG=/etc/seatunnel/seatunnel.yaml ./bin/seatunnel-quorum-controller.sh
```

The script runs `SeaTunnelQuorumController` against `$SEATUNNEL_CONFIG` (default
`config/seatunnel.yaml`) with the distribution on the classpath. It needs a `cluster.backend: raft`
configuration whose `cluster.node-id` is listed in `cluster.controller.voters` and whose
`cluster.controller.metadata-dir` points at a writable directory. It refuses a local-mode
configuration, a `hazelcast` backend, a worker-only role, a missing node id, and, for a
multi-controller cluster, a metadata directory that was not initialized — format every controller
with the same `--cluster-id` first. The process logs its group id and address and then waits to be
elected leader; on SIGTERM it closes the Ratis server and releases `controller.lock`.

## Running a worker process

A quorum worker runs as its own process and starts no Hazelcast member. It discovers the cluster id
from the controllers, binds its engine RPC listener on `cluster.worker.host` and
`cluster.worker.rpc-port`, registers that address with the coordinator and renews the lease with
`cluster.worker.heartbeat-interval`.

```bash
./bin/seatunnel-quorum-worker.sh
SEATUNNEL_CONFIG=/etc/seatunnel/seatunnel.yaml ./bin/seatunnel-quorum-worker.sh
```

The process needs `cluster.backend: raft` and a cluster role other than `master`, and at least one
controller must already be the ready leader: a worker cannot register while an election is in
progress. It serves the worker-facing task and resource methods over gRPC, reports task state,
metrics and job events to the coordinator, and exposes a fixed slot count from `slot-num`. If no
heartbeat succeeds within 0.8 × `cluster.worker.lease-timeout`, the worker isolates itself and stops
its data plane before the coordinator fences it.

## Reading quorum status

`seatunnel-metadata.sh quorum status` asks the controllers for their live view:

```bash
./bin/seatunnel-metadata.sh quorum status \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803" \
  --metadata-dir /data/seatunnel/metadata
```

Pass `--cluster-id <uuid>` instead of `--metadata-dir` when the directory is not on this host. The
command prints the leader, the current term and one line per replica with its role, commit index
and lag — how far its commit index is behind the highest commit index in the group:

```text
leader: 1
term: 7
replicas:
  1 host1:5803 LEADER commit=152 lag=0
  2 host2:5803 FOLLOWER commit=152 lag=0
  3 host3:5803 FOLLOWER commit=151 lag=1
```

It reads through the Raft group-management API, so any reachable voter can answer, and it exits
non-zero when no controller answers. `leader: none` or a `CANDIDATE` role means an election is in
progress or the quorum is lost.

### Changing the controller set

Adding or removing a controller is a committed configuration change, so every replica ends up with
the same voter list and `quorum status` shows it. `--voters` only has to reach the group; the command
reads the current configuration from the group before the change.

```bash
# add a controller
./bin/seatunnel-metadata.sh quorum controller add \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803" \
  --controller 4@host4:5803 --metadata-dir /data/seatunnel/metadata

# remove a controller
./bin/seatunnel-metadata.sh quorum controller remove \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803,4@host4:5803" \
  --controller 4 --metadata-dir /data/seatunnel/metadata
```

Start the new controller before adding it: same cluster id, metadata directory initialized with
`format`, and a `cluster.controller.voters` list that includes itself. It joins as a follower; the
leader catches it up and then commits the larger configuration, so the change does not complete if
the new controller never becomes reachable. Remove a controller while the rest of the quorum is
healthy, then stop that process; the removed process keeps running until it is stopped, but no
longer counts for quorum. Update `cluster.controller.voters` on the remaining nodes and restart them
so a later process start uses the committed list. The last controller cannot be removed, and an id
that is already or not yet a voter is refused before anything is sent.

## Converting a Hazelcast configuration

An existing deployment already names its cluster and its members in `hazelcast.yaml`. The converter
reads that file and prints the `seatunnel.engine.cluster` section to paste into `seatunnel.yaml`:

```bash
./bin/seatunnel-config-convert.sh \
  --input config/hazelcast.yaml \
  --metadata-dir /data/seatunnel/metadata
```

Each explicit `tcp-ip` member becomes one voting controller, numbered in list order; its Hazelcast
port is dropped because that port disappears with the Hazelcast control plane. The Raft transport
port is set by `--controller-port` (default `5803`) for every controller. `--output <file>` writes
the YAML to a file instead of standard output.

Only a `tcp-ip` member list can be translated. Multicast, cloud discovery and Kubernetes discovery
name members at runtime, so the converter reports which mechanism it found and stops instead of
inventing a voter list; list the controllers in `tcp-ip` or write the voters by hand.

## Inspecting and initializing metadata directories

A controller writes metadata under `cluster.controller.metadata-dir`: a `cluster.id` marker, the
Raft log and snapshots in `raft/`, and blob payloads. Two operations need no running cluster:

```bash
./bin/seatunnel-metadata.sh inspect --file /data/seatunnel/metadata/raft/snapshot
./bin/seatunnel-metadata.sh format --metadata-dir /data/seatunnel/metadata --cluster-name seatunnel
```

`inspect` renders a snapshot portably: copy one from a controller or a backup and decode it. It
prints one fact per line — feature level, controllers, jobs, finished jobs, slots, workers and
their fences, cleanup and error-handler counters, connector jar references. Output is sorted and
contains no timestamps of its own, so a diff between two dumps shows only metadata changes. Pass
`--output <file>` to write the dump to a file instead of standard output.

`format` initializes a metadata directory and records a generated cluster id with the configured
cluster name. A directory that belongs to another cluster is refused at format time and again at
controller start, so a re-imaged host or a reused data disk cannot mix two metadata logs. The
recorded cluster id is also the Raft group id, so a restarted controller reads its existing log
under the same group instead of forming a new group on the same storage. A multi-controller
cluster must use one id on every controller: run `format` on the first controller, then pass the id
it printed with `--cluster-id` on the others (or copy the `cluster.id` file). A controller whose
directory records a different id is refused. A running controller also holds `controller.lock`, so
a second process pointed at the same directory is refused before it opens the log. Both operations
exit non-zero on failure, so they are safe in operational scripts.
