---
sidebar_position: 3
---

# SeaTunnel Engine(Zeta) Deployment

SeaTunnel Engine(Zeta) supports three different deployment modes: local mode, hybrid cluster mode, and separated cluster mode.

Each deployment mode has different usage scenarios, advantages, and disadvantages. You should choose a deployment mode according to your needs and environment.

**Local mode:** Only used for testing, each task will start an independent process, and the process will exit after the task is completed.

**Hybrid cluster mode:** The Master service and Worker service of SeaTunnel Engine are mixed in the same process. All nodes can run jobs and participate in the election to become the master, that is, the master node is also running synchronous tasks simultaneously. In this mode, Imap (saving the state information of the task to provide support for the fault tolerance of the task) data will be distributed among all nodes.

**Separated cluster mode(experimental feature):** The Master service and Worker service of SeaTunnel Engine are separated, and each service is a single process. The Master node is only responsible for job scheduling, rest api, task submission, etc., and Imap data is only stored in the Master node. The Worker node is only responsible for the execution of the task, does not participate in the election to become the master, and does not store Imap data.

**Usage suggestion:** Although [Separated Cluster Mode](separated-cluster-deployment.md) is an experimental feature, the first recommended usage will be made in the future. In the hybrid cluster mode, the Master node needs to run tasks synchronously. When the task scale is large, it will affect the stability of the Master node. Once the Master node crashes or the heartbeat times out, it will lead to the switch of the Master node, and the switch of the Master node will cause fault tolerance of all running tasks, which will further increase the load of the cluster. Therefore, we recommend using the separated mode more.

[Local Mode Deployment](local-mode-deployment.md)

[Hybrid Cluster Mode Deployment](hybrid-cluster-deployment.md)

[Separated Cluster Mode Deployment](separated-cluster-deployment.md)

## Worker assignment mode (5.0.0)

`seatunnel.engine.worker-mode` selects how jobs use workers. It is a startup setting and cannot be
changed while the cluster is running.

- `shared` (default): every job schedules its tasks on the cluster's long-lived workers. This is the
  existing behaviour and the only mode supported by the Hazelcast control plane.
- `dedicated`: each job runs only on workers launched for that job. This mode requires a control
  plane that supports per-job worker provisioning, which is the Raft control plane (the default
  backend in 5.0.0). With the Hazelcast control plane a node configured as `dedicated` fails at
  startup instead of silently falling back to shared mode.

Local mode (`-e local`) runs in a single process, does not read `worker-mode`, and performs no
startup validation of it.

In dedicated mode the engine reads `seatunnel.engine.dedicated-worker.*` for worker defaults and
limits. The number of workers is derived from the slots a job needs, so there is no worker-count
key. These keys do not take effect in shared mode.

A dedicated worker that exits is replaced with exponential backoff. After
`max-consecutive-startup-failures` consecutive replacement failures the job fails and its remaining
workers are reclaimed, so a worker that exits immediately (for example from an undersized heap)
cannot cause an endless launch loop.

```yaml
seatunnel:
  engine:
    worker-mode: shared          # shared (default) or dedicated
    dedicated-worker:
      default-memory-mb: 2048    # total memory of one dedicated worker, including JVM overhead
      default-cpu-cores: 1
      default-slots: 2           # worker count is derived from this value
      startup-timeout-millis: 120000
      max-count-per-job: 100     # a job needing more workers is rejected, not truncated
      max-memory-mb-per-worker: 8192
      max-memory-mb-per-host: 16384  # when unset, the agent-reported host capacity is used
      max-concurrent-launches-per-host: 2
      restart-backoff-millis: 1000      # first replacement delay; doubles per consecutive failure
      restart-backoff-max-millis: 30000 # upper bound of the replacement delay
      max-consecutive-startup-failures: 3  # job fails after this many failed replacements in a row
      port-range: "0"            # 0 lets the operating system choose a port
```

A job may override the cluster defaults for its own workers with `env` keys. The resolved plan is
persisted with the job, so a coordinator change does not give the running job a different worker
count or specification:

```hocon
env {
  job.worker.memory-mb = 4096   # optional; defaults to dedicated-worker.default-memory-mb
  job.worker.cpu-cores = 2      # optional; defaults to dedicated-worker.default-cpu-cores
  job.worker.slots = 4          # optional; defaults to dedicated-worker.default-slots
}
```

An override that exceeds `max-memory-mb-per-worker`, or that derives more than
`max-count-per-job` workers, fails the job before it schedules any task. These keys are ignored on
a cluster that runs in `shared` mode.

The agent launches every child with the installation that runs the resident worker: it requires
`bin/seatunnel-cluster.sh` under `SEATUNNEL_HOME`, inherits the parent's `SEATUNNEL_CONFIG`, and
writes each child's output under `logs/dedicated-worker/<job-id>/<resource-id>`. The agent keeps the
child process state under `tmp/dedicated-worker`, so restarting an agent adopts the children that
are still alive instead of killing them. `port-range` accepts `0` (the operating system chooses),
one port, or an ascending `start-end` range; configure a range when a firewall allows only fixed
ports. A port is released when its child is reclaimed, and the child's log directory is removed with
it.
