---
sidebar_position: 3
---

# SeaTunnel Engine(Zeta) 安装部署

SeaTunnel Engine(Zeta) 支持三种不同的部署模式：本地模式、混合集群模式和分离集群模式。

每种部署模式都有不同的使用场景和优缺点。在选择部署模式时，您应该根据您的需求和环境来选择。

Local模式：只用于测试，每个任务都会启动一个独立的进程，任务运行完成后进程会退出。

混合集群模式：SeaTunnel Engine 的Master服务和Worker服务混合在同一个进程中，所有节点都可以运行作业并参与选举成为master，即master节点也在同时运行同步任务。在该模式下，Imap(保存任务的状态信息用于为任务的容错提供支持)数据会分布在所有节点中。

分离集群模式（实验性功能）：SeaTunnel Engine 的Master服务和Worker服务分离，每个服务单独一个进程。Master节点只负责作业调度，rest api，任务提交等，Imap数据只存储在Master节点中。Worker节点只负责任务的执行，不参与选举成为master，也不存储Imap数据。

使用建议：虽然[分离集群模式](separated-cluster-deployment.md)目前仍是实验性功能，但它是未来首推的使用方式。在混合集群模式下，Master节点要同步运行任务，当任务规模较大时，会影响Master节点的稳定性，一但Master节点宕机或心跳超时，会导致Master节点切换，Master节点切换会导致所有正在运行的任务进行容错，会进一步增长集群的负载。因此，我们更建议使用分离模式。

[Local模式部署](local-mode-deployment.md)

[混合集群模式部署](hybrid-cluster-deployment.md)

[分离集群模式部署](separated-cluster-deployment.md)

## Worker 分配模式（5.0.0）

`seatunnel.engine.worker-mode` 决定作业如何使用 Worker。它是启动期配置，集群运行中不能修改。

- `shared`（默认）：所有作业都在集群常驻的 Worker 上运行任务。这是现有行为，也是 Hazelcast 控制面唯一支持的模式。
- `dedicated`：每个作业只运行在为自己拉起的 Worker 上。该模式要求控制面具备按作业拉起 Worker 的能力，即 5.0.0 默认的 Raft 控制面；使用 Hazelcast 控制面时，配置为 `dedicated` 的节点会在启动阶段直接报错，不会悄悄退回共享模式。

Local 模式（`-e local`）在单个进程内运行，不读取 `worker-mode`，也不对它做启动校验。

独占模式下，引擎从 `seatunnel.engine.dedicated-worker.*` 读取 Worker 的默认规格与上限。Worker 数量由作业需要的 slot 数算出，因此没有配置数量的键。这些键在共享模式下不生效。

独占 Worker 异常退出后按指数退避补建；连续补建失败达到 `max-consecutive-startup-failures` 次后判作业失败并回收其余 Worker，避免 Worker 刚启动就退出（例如堆内存配置过小）时陷入无限拉起循环。

```yaml
seatunnel:
  engine:
    worker-mode: shared          # shared（默认）或 dedicated
    dedicated-worker:
      default-memory-mb: 2048    # 单个 Worker 的总内存，包含 JVM 开销
      default-cpu-cores: 1
      default-slots: 2           # Worker 数量由该值算出
      startup-timeout-millis: 120000
      max-count-per-job: 100     # 超出上限的作业被拒绝，不截断
      max-memory-mb-per-worker: 8192
      max-memory-mb-per-host: 16384  # 未配置时以代理上报的机器容量为准
      max-concurrent-launches-per-host: 2
      restart-backoff-millis: 1000      # 首次补建延迟，连续失败后翻倍
      restart-backoff-max-millis: 30000 # 补建延迟上限
      max-consecutive-startup-failures: 3  # 连续补建失败达到该次数后判作业失败
      port-range: "0"            # 0 表示由操作系统分配端口
```

作业可以在 `env` 中覆盖自己 Worker 的集群默认规格。解析后的计划会随作业持久化，因此协调者切换不会
让运行中的作业得到不同的 Worker 数量或规格：

```hocon
env {
  job.worker.memory-mb = 4096   # 可选，默认取 dedicated-worker.default-memory-mb
  job.worker.cpu-cores = 2      # 可选，默认取 dedicated-worker.default-cpu-cores
  job.worker.slots = 4          # 可选，默认取 dedicated-worker.default-slots
}
```

覆盖值超过 `max-memory-mb-per-worker`，或由此算出的 Worker 数超过 `max-count-per-job` 时，作业会在
调度任何任务之前失败。共享模式下这些键不生效。

代理使用常驻 Worker 所在的安装目录拉起子进程：要求 `SEATUNNEL_HOME` 下存在
`bin/seatunnel-cluster.sh`，子进程继承父进程的 `SEATUNNEL_CONFIG`，输出写入
`logs/dedicated-worker/<job-id>/<resource-id>`。子进程状态保存在 `tmp/dedicated-worker`，因此
重启代理时会接管仍然存活的子进程，而不是把它们杀掉。`port-range` 支持 `0`（由操作系统选择）、
单个端口或递增的 `start-end` 范围；防火墙只放行固定端口时应配置范围。子进程被回收时端口随之释放，
其日志目录也会被删除。
