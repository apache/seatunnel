---
sidebar_position: 6
---

# 部署 SeaTunnel Engine 分离模式集群

SeaTunnel Engine 的Master服务和Worker服务分离，每个服务单独一个进程。Master节点只负责作业调度，RESTful API，任务提交等，Imap数据只存储在Master节点中。Worker节点只负责任务的执行，不参与选举成为master，也不存储Imap数据。

在所有Master节点中，同一时间只有一个Master节点工作，其他Master节点处于standby状态。当当前Master节点宕机或心跳超时，会从其它Master节点中选举出一个新的Master Active节点。

这是最推荐的一种使用方式，在该模式下Master的负载会很小，Master有更多的资源用来进行作业的调度，任务的容错指标监控以及提供rest api服务等，会有更高的稳定性。同时Worker节点不存储Imap的数据，所有的Imap数据都存储在Master节点中，即使Worker节点负载高或者挂掉，也不会导致Imap数据重新分布。


## 最小化部署配置

以下列出分离集群各角色节点的最少数量与 HA 推荐数量，供初次部署规划参考。详细配置参数说明见后续各节。

**节点要求**

| 角色 | 最少数量 | 推荐（HA） | 说明 |
|------|----------|------------|------|
| Master | 1 | 2 | 负责调度与 IMap 数据存储 |
| Worker | 1 | 2+ | 负责任务执行 |

:::tip

单个 Master 节点可以正常启动和运行，但不具备高可用能力。若需 HA，Master 至少部署 2 个：默认 `backup-count: 1` 要求至少 2 个 Master 节点才能存放 IMap 备份副本，否则单个 Master 宕机后集群将无法自愈。

:::


## 1. 下载

[下载和制作SeaTunnel安装包](download-seatunnel.md)

## 2 配置 SEATUNNEL_HOME

您可以通过添加 `/etc/profile.d/seatunnel.sh` 文件来配置 `SEATUNNEL_HOME` 。`/etc/profile.d/seatunnel.sh` 的内容如下：

```
export SEATUNNEL_HOME=${seatunnel install path}
export PATH=$PATH:$SEATUNNEL_HOME/bin
```

## 3. 配置 Master 节点 JVM 选项

Master节点的JVM参数在`$SEATUNNEL_HOME/config/jvm_master_options`文件中配置。

```shell
# JVM Heap
-Xms16g
-Xmx16g

# JVM Dump
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/tmp/seatunnel/dump/zeta-server

# Metaspace
-XX:MaxMetaspaceSize=2g

# G1GC
-XX:+UseG1GC

```

Worker节点的JVM参数在`$SEATUNNEL_HOME/config/jvm_worker_options`文件中配置。

```shell
# JVM Heap
-Xms16g
-Xmx16g

# JVM Dump
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/tmp/seatunnel/dump/zeta-server

# Metaspace
-XX:MaxMetaspaceSize=2g

# G1GC
-XX:+UseG1GC

```

以上示例使用 16 GB JVM 堆内存。对于大规模数据处理场景，建议使用 32 GB JVM 堆内存。

## 4. 配置 SeaTunnel Engine

SeaTunnel Engine 提供许多功能，需要在 `seatunnel.yaml` 中进行配置。.

### 4.1 Imap中数据的备份数设置（该参数在Worker节点无效）

SeaTunnel Engine 基于 [Hazelcast IMDG](https://docs.hazelcast.com/imdg/4.1/) 实现集群管理。集群的状态数据（作业运行状态、资源状态）存储在 [Hazelcast IMap](https://docs.hazelcast.com/imdg/4.1/data-structures/map)。
存储在 Hazelcast IMap 中的数据将在集群的所有节点上分布和存储。Hazelcast 会分区存储在 Imap 中的数据。每个分区可以指定备份数量。
因此，SeaTunnel Engine 可以实现集群 HA，无需使用其他服务（例如 zookeeper）。

`backup count` 是定义同步备份数量的参数。例如，如果设置为 1，则分区的备份将放置在一个其他成员上。如果设置为 2，则将放置在两个其他成员上。

我们建议 `backup-count` 的值为 `max(1, min(5, N/2))`。`N` 是 Master 节点的数量。

```yaml
seatunnel:
    engine:
        backup-count: 1
        # 其他配置
```

:::tip

由于在分离集群模式下，Worker节点不存储Imap数据，因此Worker节点的`backup-count`配置无效。如果Master和Worker进程在同一个机器上启动，Master和Worker会共用`seatunnel.yaml`配置文件，此时Worker节点服务会忽略`backup-count`配置。

:::

### 4.2 Slot配置（该参数在Master节点无效）

Slot数量决定了集群节点可以并行运行的任务组数量。一个任务需要的Slot的个数公式为 N = 2 + P(任务配置的并行度)。 默认情况下SeaTunnel Engine的slot个数为动态，即不限制个数。
我们建议slot的个数设置为节点CPU核心数的2倍, 这也是当 `dynamic-slot` 设置为 false 且未设置 `slot-num` 时的默认值。

动态slot个数（默认）配置如下：

```yaml
seatunnel:
    engine:
        slot-service:
            dynamic-slot: true
        # 其他配置
```

静态slot个数配置如下：

```yaml
seatunnel:
    engine:
        slot-service:
            dynamic-slot: false
            slot-num: 20
```

:::tip

由于在分离集群模式下，Master节点不运行任务，所以Master服务不会启动Slot服务，因此Master节点的`slot-service`配置无效。如果Master和Worker进程在同一个机器上启动，Master和Worker会共用`seatunnel.yaml`配置文件，此时Master节点服务会忽略`slot-service`配置。

:::

### 4.3 检查点管理器（该参数在Worker节点无效）

与 Flink 一样，SeaTunnel Engine 支持 Chandy–Lamport 算法。因此，可以实现无数据丢失和重复的数据同步。

**interval**

两个检查点之间的间隔，单位是毫秒。如果在作业配置文件的 `env` 中配置了 `checkpoint.interval` 参数，将以作业配置文件中设置的为准。

**timeout**

检查点的超时时间。如果在超时时间内无法完成检查点，则会触发检查点失败，作业失败。如果在作业的配置文件的`env`中配置了`checkpoint.timeout`参数，将以作业配置文件中设置的为准。

**min-pause**

连续检查点之间的最小暂停时间(以毫秒为单位)，确保检查点不会频繁触发。

示例

```yaml
seatunnel:
    engine:
        backup-count: 1
        print-execution-info-interval: 10
        slot-service:
            dynamic-slot: true
        checkpoint:
            interval: 300000
            timeout: 10000
            min-pause: 5000
```

**checkpoint storage**

检查点是一种容错恢复机制。这种机制确保程序在运行时，即使突然遇到异常，也能自行恢复。检查点定时触发，每次检查点进行时每个Task都会被要求将自身的状态信息（比如读取kafka时读取到了哪个offset）上报给检查点线程，由该线程写入一个分布式存储（或共享存储）。当任务失败然后自动容错恢复时，或者通过seatunnel.sh -r 指令恢复之前被暂停的任务时，会从检查点存储中加载对应作业的状态信息，并基于这些状态信息进行作业的恢复。

如果集群的节点大于1，检查点存储必须是一个分布式存储，或者共享存储，这样才能保证任意节点挂掉后依然可以在另一个节点加载到存储中的任务状态信息。

:::tip

检查点配置只有Master服务才会读取，Worker服务不会读取检查点配置。如果Master和Worker进程在同一个机器上启动，Master和Worker会共用`seatunnel.yaml`配置文件，此时Worker节点服务会忽略`checkpoint`配置。

:::

有关检查点存储的信息，您可以查看 [Checkpoint Storage](checkpoint-storage.md)

### 4.4 历史作业过期配置

每个完成的作业的信息，如状态、计数器和错误日志，都存储在 IMap 对象中。随着运行作业数量的增加，内存会增加，最终内存将溢出。因此，您可以调整 `history-job-expire-minutes` 参数来解决这个问题。此参数的时间单位是分钟。默认值是 1440 分钟，即一天。

示例

```yaml
seatunnel:
  engine:
    history-job-expire-minutes: 1440
```

SeaTunnel 还会在分布式 Map 中短暂保留终态作业状态，然后再统一删除。这个保留窗口由 `state-cleanup-delay-ms` 控制，默认值是 `60000` 毫秒。短暂保留终态 tombstone 可以让晚到的异步回调读到终态，而不是直接遇到缺失的状态项。将它设置为 `0` 会恢复更激进的清理策略，但也会缩小终态竞态的保护窗口。

```yaml
seatunnel:
  engine:
    state-cleanup-delay-ms: 60000
```

`/system-monitoring-information` REST API 会向每个集群成员收集健康指标。所有成员共享一个由 `health-metrics-timeout-seconds` 控制的统一截止时间，默认值为 `3` 秒。在截止时间内未应答的成员会以带地址和 `timeout` 标记的条目返回，而不是一直阻塞整个响应，因此该 API 的总耗时不会随失联成员数量而增长。

```yaml
seatunnel:
  engine:
    health-metrics-timeout-seconds: 3
```

### 4.5 类加载器缓存模式

此配置主要解决不断创建和尝试销毁类加载器所导致的资源泄漏问题。
如果您遇到与metaspace空间溢出相关的异常，您可以尝试启用此配置。
为了减少创建类加载器的频率，在启用此配置后，SeaTunnel 在作业完成时不会尝试释放相应的类加载器，以便它可以被后续作业使用，也就是说，当运行作业中使用的 Source/Sink 连接器类型不是太多时，它更有效。
默认值是 true。
示例

```yaml
seatunnel:
  engine:
    classloader-cache-mode: true
```

### 4.6 IMap持久化配置(该参数在Worker节点无效)

:::tip

由于在分离集群模式下，只有Master节点存储Imap数据，Worker节点不存储Imap数据，所以Worker服务不会读取该参数项。

:::

在SeaTunnel中，我们使用IMap(一种分布式的Map，可以实现数据跨节点跨进程的写入的读取 有关详细信息，请参阅 [Hazelcast Map](https://docs.hazelcast.com/imdg/4.2/data-structures/map)) 来存储每个任务及其task的状态，以便在任务所在节点宕机后，可以在其他节点上获取到任务之前的状态信息，从而恢复任务实现任务的容错。

默认情况下Imap的信息只是存储在内存中，我们可以设置Imap数据的复本数，具体可参考(4.1 Imap中数据的备份数设置)，如果复本数是2，代表每个数据会同时存储在2个不同的节点中。一旦节点宕机，Imap中的数据会重新在其它节点上自动补充到设置的复本数。但是当所有节点都被停止后，Imap中的数据会丢失。当集群节点再次启动后，所有之前正在运行的任务都会被标记为失败，需要用户手工通过seatunnel.sh -r 指令恢复运行。

为了解决这个问题，我们可以将Imap中的数据持久化到外部存储中，如HDFS、OSS等。这样即使所有节点都被停止，Imap中的数据也不会丢失，当集群节点再次启动后，所有之前正在运行的任务都会被自动恢复。

下面介绍如何使用 MapStore 持久化配置。有关详细信息，请参阅 [Hazelcast Map](https://docs.hazelcast.com/imdg/4.2/data-structures/map)

**type**

imap 持久化的类型，目前仅支持 `hdfs`。

**namespace**

它用于区分不同业务的数据存储位置，如 OSS 存储桶名称。

**clusterName**

此参数主要用于集群隔离， 我们可以使用它来区分不同的集群，如 cluster1、cluster2，这也用于区分不同的业务。

**fs.defaultFS**

我们使用 hdfs api 读写文件，因此使用此存储需要提供 hdfs 配置。

如果您使用 HDFS，可以像这样配置：

```yaml
map:
  engine*:
    map-store:
      enabled: true
      initial-mode: EAGER
      factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
      properties:
        type: hdfs
        namespace: /tmp/seatunnel/imap
        clusterName: seatunnel-cluster
        storage.type: hdfs
        fs.defaultFS: hdfs://localhost:9000
```

如果没有 HDFS，并且您的集群只有一个节点，您可以像这样配置使用本地文件：

```yaml
map:
  engine*:
    map-store:
      enabled: true
      initial-mode: EAGER
      factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
      properties:
        type: hdfs
        namespace: /tmp/seatunnel/imap
        clusterName: seatunnel-cluster
        storage.type: hdfs
        fs.defaultFS: file:///
```

说明：`engine_runningJobMetrics` 保存的是高频运行时指标快照，`engine_checkpoint_monitor`
保存的是 REST API 使用的 checkpoint overview/history。即使通过 `map.engine*` 配置了
`map-store`，它们也会被有意排除在持久化 IMAP 存储之外，以避免仅用于可观测性的状态导致 WAL
持续膨胀。Engine 重启后，running-job metrics 由后续 report 重新构建，checkpoint
overview/history 从下一次 checkpoint 开始重新记录，而不会延续重启前的状态。

如果您使用 OSS，可以像这样配置：

```yaml
map:
  engine*:
    map-store:
      enabled: true
      initial-mode: EAGER
      factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
      properties:
        type: hdfs
        namespace: /tmp/seatunnel/imap
        clusterName: seatunnel-cluster
        storage.type: oss
        block.size: block size(bytes)
        oss.bucket: oss://bucket name/
        fs.oss.accessKeyId: OSS access key id
        fs.oss.accessKeySecret: OSS access key secret
        fs.oss.endpoint: OSS endpoint
```

如果要通过环境变量提供 OSS 凭据，请删除 `fs.oss.accessKeyId` 和
`fs.oss.accessKeySecret`，并增加：

```yaml
        fs.oss.credentials.provider: com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider
```

该 Provider 读取 `OSS_ACCESS_KEY_ID` 和 `OSS_ACCESS_KEY_SECRET`，临时凭据还可使用
`OSS_SESSION_TOKEN`。

注意：使用OSS 时，确保 lib目录下有这几个jar。

其中 `seatunnel-shade-hadoop3-uber` 来自 [Apache SeaTunnel Shade](https://github.com/apache/seatunnel-shade) 项目，它是对 Hadoop 客户端的 shaded（包重定位）版本，所有第三方类被重定位到 `org.apache.seatunnel.shade.*` 下，避免与 SeaTunnel 自身的依赖产生类路径冲突。请使用 SeaTunnel 发行包 `lib/` 目录自带的 Hadoop Uber JAR。

```
aliyun-sdk-oss-3.4.1.jar
hadoop-aliyun-3.1.4.jar
jdom-1.1.jar
netty-buffer-4.1.89.Final.jar
netty-common-4.1.89.Final.jar
seatunnel-shade-hadoop3-uber-*.jar
```

可以使用 S3 进行 IMap 持久化存储。

S3 的配置属性遵循 Hadoop S3A 文件系统（Native S3）标准。具体来说，我们使用 fs.s3a.access.key 和 fs.s3a.secret.key 属性，以确保与现有基于 Hadoop 的生态系统兼容。

如果您想使用 S3 兼容存储（例如 Minio），可以这样配置：

```yaml
map:
   engine*:
     map-store:
       enabled: true
       initial-mode: EAGER
       factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
       properties:
         type: hdfs
         namespace: /seatunnel/engine
         clusterName: seatunnel
         storage.type: s3
         s3.bucket: s3a://your-bucket
         fs.defaultFS: s3a://your-bucket
         fs.s3a.endpoint: http://your-minio-endpoint:port
         fs.s3a.path.style.access: true
         fs.s3a.access.key: YOUR_ACCESS_KEY
         fs.s3a.secret.key: YOUR_SECRET_KEY
         fs.s3a.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
```

注意：使用 S3 时，确保 lib 目录下有以下几个 jar。

以下两个 JAR 均来自 [Apache SeaTunnel Shade](https://github.com/apache/seatunnel-shade) 项目：
- `seatunnel-shade-hadoop3-uber` — 包重定位后的 shaded Hadoop 客户端
- `seatunnel-shade-hadoop-aws` — 包重定位后的 shaded Hadoop AWS 连接器

版本号格式为 `${library.version}-${seatunnel.shade.version}`（例如 `3.1.4-3.0.0`），具体版本请参考 SeaTunnel 发行包中实际包含的 JAR 文件名。

```
seatunnel-shade-hadoop3-uber-${seatunnel.shade.hadoop.version}-${seatunnel.shade.version}.jar
seatunnel-shade-hadoop-aws-${seatunnel.shade.hadoop-aws.version}-${seatunnel.shade.version}.jar
```

如果您使用 GCS，可以像这样配置：

```yaml
map:
  engine*:
    map-store:
      enabled: true
      initial-mode: EAGER
      factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
      properties:
        type: hdfs
        namespace: /seatunnel/imap
        clusterName: seatunnel-cluster
        storage.type: gcs
        gcs.bucket: gs://your-bucket
        # 可选，未配置时使用 Application Default Credentials（例如 GKE Workload Identity）
        fs.gs.auth.service.account.json.keyfile: /path/to/service-account-key.json
```

注意：IMap 的 WAL 写入器每次更新都会重写当前对象（与 S3、OSS 相同），而 GCS 对同一对象名的写入频率限制约为每秒一次，因此 GCS 作为 IMap 持久化存储更适合 IMap 更新频率较低或中等的场景。

注意：使用 GCS 时，确保 lib 目录下有这几个jar。

```
gcs-connector-hadoop3-2.2.33-shaded.jar
seatunnel-shade-hadoop3-uber-*.jar
```

### 4.7 作业调度策略

当资源不足时，作业调度策略可以配置为以下两种模式：

1. `WAIT`：等待资源可用。
2. `REJECT`：拒绝作业，默认值。

示例

```yaml
seatunnel:
  engine:
    job-schedule-strategy: WAIT
```

`job-schedule-strategy` 的行为不受 `dynamic-slot` 影响。当资源不足时，`WAIT` 会将作业保持在等待队列中并每隔 3 秒重试调度，`REJECT` 则直接使作业失败。

### 4.8 Coordinator Service

CoordinatorService 提供了每个作业从 LogicalDag 到 ExecutionDag，再到 PhysicalDag 的生成流程， 并最终创建作业的 JobMaster 进行作业的调度执行和状态监控

**core-thread-num**

配置 CoordinatorService 线程池核心线程数量

**max-thread-num**

CoordinatorService 线程池的最大线程数（即线程池的 `maximumPoolSize`），默认值为 `Integer.MAX_VALUE`。

Example

```yaml
seatunnel:
  engine:
    coordinator-service:
      core-thread-num: 30
      max-thread-num: 1000
```

### 4.9 作业指标分区数量（此参数在 Worker 节点上无效）

新的配置选项 JOB_METRICS_PARTITION_COUNT 用于控制在 Hazelcast IMap 中存储运行作业指标时所使用的分区数量。

- 默认值: 1（单个 key，向后兼容）

- 用法: 增加该值可以将指标分布到多个分区中，从而在大量任务同时更新指标时减少竞争。

示例:

```yaml
seatunnel:
  engine:
    job-metrics-partition-count: 4
```

上述配置会将指标分布到 4 个分区中，而不是使用单个 key。

当任务数量超过约 20,000 时，增加分区数量可以显著提高性能。
作为实用指导，分区数量约 1,000–2,000 往往在减少锁竞争和最小化开销之间提供最佳平衡。
建议以此值开始，并根据集群规模和工作负载特性进行调整。

注意:
在高并发竞争的情况下，增加分区数量可能会提高并行度；但如果设置过大，会引入额外的分布与合并开销，从而降低整体性能。
分区数量应在作业启动前进行配置。如果在作业已启动后更改，可能导致指标键不匹配，因此建议在修改此选项后重启 SeaTunnel。

## 5. 配置 SeaTunnel Engine 网络服务

所有 SeaTunnel Engine 网络相关的配置都在 `hazelcast-master.yaml`和`hazelcast-worker.yaml` 文件中.

### 5.1 集群名称

SeaTunnel Engine 节点使用 `cluster-name` 来确定另一个节点是否与自己在同一集群中。如果两个节点之间的集群名称不同，SeaTunnel 引擎将拒绝服务请求。

### 5.2 网络

基于 [Hazelcast](https://docs.hazelcast.com/imdg/4.1/clusters/discovery-mechanisms), 一个 SeaTunnel Engine 集群是由运行 SeaTunnel Engine 服务器的集群成员组成的网络。 集群成员自动加入一起形成集群。这种自动加入是通过集群成员使用的各种发现机制来相互发现的。

请注意，集群形成后，集群成员之间的通信始终通过 TCP/IP 进行，无论使用的发现机制如何。

SeaTunnel Engine 使用以下发现机制。

#### TCP

您可以将 SeaTunnel Engine 配置为完整的 TCP/IP 集群。有关配置详细信息，请参阅 [Discovering Members by TCP section](tcp.md)。

在分离集群模式下，Master和Worker服务使用不同的端口。

Master节点网络配置 `hazelcast-master.yaml`

```yaml

hazelcast:
  cluster-name: seatunnel
  network:
    rest-api:
      enabled: false
      endpoint-groups:
        CLUSTER_WRITE:
          enabled: true
        DATA:
          enabled: true
    join:
      tcp-ip:
        enabled: true
        member-list:
          - master-node-1:5801
          - master-node-2:5801
          - worker-node-1:5802
          - worker-node-2:5802
    port:
      auto-increment: false
      port: 5801
  properties:
    hazelcast.heartbeat.failuredetector.type: phi-accrual
    hazelcast.heartbeat.interval.seconds: 2
    hazelcast.max.no.heartbeat.seconds: 180
    hazelcast.heartbeat.phiaccrual.failuredetector.threshold: 10
    hazelcast.heartbeat.phiaccrual.failuredetector.sample.size: 200
    hazelcast.heartbeat.phiaccrual.failuredetector.min.std.dev.millis: 100
```

Worker节点网络配置 `hazelcast-worker.yaml`

```yaml

hazelcast:
  cluster-name: seatunnel
  network:
    join:
      tcp-ip:
        enabled: true
        member-list:
          - master-node-1:5801
          - master-node-2:5801
          - worker-node-1:5802
          - worker-node-2:5802
    port:
      auto-increment: false
      port: 5802
  properties:
    hazelcast.heartbeat.failuredetector.type: phi-accrual
    hazelcast.heartbeat.interval.seconds: 2
    hazelcast.max.no.heartbeat.seconds: 180
    hazelcast.heartbeat.phiaccrual.failuredetector.threshold: 10
    hazelcast.heartbeat.phiaccrual.failuredetector.sample.size: 200
    hazelcast.heartbeat.phiaccrual.failuredetector.min.std.dev.millis: 100
```

TCP 是我们建议在独立 SeaTunnel Engine 集群中使用的方式。

另一方面，Hazelcast 提供了一些其他的服务发现方法。有关详细信息，请参阅  [Hazelcast Network](https://docs.hazelcast.com/imdg/4.1/clusters/setting-up-clusters)

## 6. 启动 SeaTunnel Engine Master 节点

可以通过守护进程使用 `-d` 参数启动。

```shell
mkdir -p $SEATUNNEL_HOME/logs
./bin/seatunnel-cluster.sh -d -r master
```

日志将写入 `$SEATUNNEL_HOME/logs/seatunnel-engine-master.log`

## 7. 启动 SeaTunnel Engine Worker 节点

可以通过守护进程使用 `-d` 参数启动。

```shell
mkdir -p $SEATUNNEL_HOME/logs
./bin/seatunnel-cluster.sh -d -r worker
```

日志将写入 `$SEATUNNEL_HOME/logs/seatunnel-engine-worker.log`

> 如果 Worker 先于任何 Master 启动，它会在 `hazelcast.max.join.seconds`（默认 300 秒）内持续重试配置的 master 地址，并在等待期间输出 `This lite member cannot assume the master role ...` 日志。

### 7.1 恢复进入排空状态的 Worker（`WORKER_DRAINING`）

当槽位释放过程中任务组清理失败，且该失败属于不可重试错误（例如执行退出活跃索引后 `Task#close()` 或类加载器回收抛错），或已耗尽有界重试次数时，`DefaultSlotService` 会将该 Worker 切换为 `WORKER_DRAINING` 状态。

- **为什么采用失败关闭（fail-closed）：** 如果在旧任务资源可能仍存活的情况下复用槽位，会带来内存破坏、类加载器泄漏或重复执行风险。因此 Worker 会保持失败槽位的容量为已占用状态，并拒绝通过普通的槽位服务重置（`ResetResourceOperation`）清除 `WORKER_DRAINING`。
- **对该 Worker 上其他空闲槽位的影响：** 一旦进入 `WORKER_DRAINING`，该 Worker 上其余空闲槽位与未分配资源也会停止对外调度（`requestSlot` 拒绝新分配，`WorkerProfile` 上报的空闲槽位和未分配资源均为 `0`）。该 Worker 上已运行的其他健康作业不会被强制中断，完成时仍可正常释放自身槽位，但释放后的槽位不会重新对外开放分配。如果集群中没有其他可用 Worker，新作业在 `WAIT` 策略下会保持 `PENDING`。
- **如何识别进入排空状态的 Worker：** 在 `$SEATUNNEL_HOME/logs/seatunnel-engine-worker.log` 中搜索以下日志：
  - 进入排空状态：
    `slot release cleanup failed; transitioning worker to WORKER_DRAINING and keeping capacity unavailable, jobID: <jobID>, slotId: <slotId>, sequence: <sequence>, retryCount: <retryCount>, state: WORKER_DRAINING, reason: <reason>`
  - 拒绝新的槽位申请：
    `rejecting slot request while worker is in WORKER_DRAINING state, jobID: <jobID>, reason: <reason>`
  - 拒绝槽位服务重置：
    `ignoring slot service reset while worker is in WORKER_DRAINING state (<count> unresolved failed slot cleanup(s)): <reason>`
- **由谁负责替换排空的 Worker：** 在分离集群与混合集群模式下，SeaTunnel 的 `StandaloneResourceManager` 不会自动停止或重启 Worker JVM。**集群运维人员**（或管理 Worker 进程的外部编排器 / 进程监管工具，例如 systemd 或 Kubernetes）负责替换该 Worker。
- **替换前如何核查运行中作业与集群容量：**
  - 调用 `GET /resource/workers` 查看各已注册 Worker 的 `totalSlots`、`freeSlots`、`usedSlots` 和 `runningJobIds`。处于 `WORKER_DRAINING` 的 Worker 即使存在未运行任务的槽位，其 `freeSlots` 也会显示为 `0`。
  - 调用 `GET /overview`、`GET /running-jobs` 和 `GET /pending-jobs`，确认该 Worker 上是否仍有运行中的作业，以及是否有新作业正在等待容量。
- **安全的 Worker 下线与替换/重启步骤：**
  1. 通过 `GET /resource/workers` 与 `GET /running-jobs` 确认受影响的 Worker 地址及其上仍在运行的作业。如果该 Worker 上仍有关键流作业运行，请等待其结束或先通过 savepoint 停止。
  2. **仅**停止该排空 Worker 的 JVM 进程（通过进程监管工具、容器编排器或终止对应 Worker 的 `SeaTunnelServer` 进程）。除非确实要停止整个集群，否则**不要**执行 `bin/stop-seatunnel-cluster.sh`。
  3. 等待 `GET /resource/workers` 中不再出现该排空 Worker，并确认其他健康 Worker 上的作业仍保持 `RUNNING`。
  4. 启动全新的替换 Worker 进程（执行 `./bin/seatunnel-cluster.sh -d -r worker`，或由编排器重建对应 Pod / 服务）。
  5. 通过 `GET /resource/workers` 和 `GET /overview` 验证恢复情况：新 Worker 会以完整的配置槽位数且无遗留分配重新注册，原本处于 `PENDING` 的作业会被调度到全新的槽位分配序列（`sequence`）上运行。
- **为什么 `reset()` 不能绕过未完成的清理：** `ResetResourceOperation`（`DefaultSlotService.reset()`）有意拒绝清除 `WORKER_DRAINING` 状态、活跃分配、存活上下文以及仍在释放中的记录。在同一个 JVM 内重置槽位计数无法证明失败的 `close()` 或类加载器释放已经安全完成；替换 Worker JVM 才是受支持的恢复边界。

## 8. 安装 SeaTunnel Engine 客户端

### 8.1 和服务端一样设置`SEATUNNEL_HOME`

您可以通过添加 `/etc/profile.d/seatunnel.sh` 文件来配置 `SEATUNNEL_HOME` 。`/etc/profile.d/seatunnel.sh` 的内容如下：

```
export SEATUNNEL_HOME=${seatunnel install path}
export PATH=$PATH:$SEATUNNEL_HOME/bin
```

## 9. 提交作业和管理作业

### 9.1 使用 SeaTunnel Engine 客户端提交作业

#### 安装 SeaTunnel Engine 客户端

##### 设置和服务器一样的`SEATUNNEL_HOME`

您可以通过添加 `/etc/profile.d/seatunnel.sh` 文件来配置 `SEATUNNEL_HOME` 。`/etc/profile.d/seatunnel.sh` 的内容如下：

```
export SEATUNNEL_HOME=${seatunnel install path}
export PATH=$PATH:$SEATUNNEL_HOME/bin
```

##### 配置 SeaTunnel Engine 客户端

所有 SeaTunnel Engine 客户端的配置都在 `hazelcast-client.yaml` 里。

**cluster-name**

客户端必须与 SeaTunnel Engine 具有相同的 `cluster-name`。否则，SeaTunnel Engine 将拒绝客户端的请求。

**network**

需要将所有 SeaTunnel Engine Master节点的地址添加到这里。

```yaml
hazelcast-client:
  cluster-name: seatunnel
  properties:
    hazelcast.logging.type: log4j2
  network:
    cluster-members:
      - master-node-1:5801
      - master-node-2:5801
```

#### 提交作业和管理作业

现在集群部署完成了，您可以通过以下教程完成作业的提交和管理：[提交和管理作业](user-command.md)

### 9.2 使用 REST API 提交作业

SeaTunnel Engine 提供了 REST API 用于提交作业。有关详细信息，请参阅 [REST API V2](rest-api-v2.md)
