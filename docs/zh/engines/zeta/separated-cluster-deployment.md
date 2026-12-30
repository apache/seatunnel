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

### 可选的作业子进程模式（实验性）

Worker 默认使用线程执行任务。在测试集群验证故障隔离时，在每台 Worker 的 `seatunnel.yaml` 文件中加入以下配置，重启 Worker 后生效。

```yaml
seatunnel:
  engine:
    job-process-limit: 2
    job-process-heap-mb: 512
```

| 配置项 | 类型 | 默认值 | 作用 |
| --- | --- | --- | --- |
| `job-process-limit` | Integer | `0` | 每台 Worker 的并发作业子进程上限。设为零时使用线程模式，不能为负数。 |
| `job-process-heap-mb` | Integer | `512` | 每个子进程的 JVM 最大堆内存（`-Xmx`），单位为 MiB，必须为正数。 |
| `job-process-max-heap-mb` | Integer | `0` | 作业可申请的最大堆内存，单位 MiB。零表示沿用 `job-process-heap-mb`。 |
| `job-process-cgroup-root` | String | `""` | 已委派给 Worker 的 Linux cgroup v2 子树绝对路径。空值表示不启用硬限制。 |
| `job-process-cpu-millis` | Integer | `0` | 每个子进程的 CPU 配额，单位为毫核，启用时至少为 10。 |
| `job-process-memory-mb` | Integer | `0` | 每个子进程的内存上限，单位为 MiB，启用时必须大于堆上限。 |
| `job-process-total-memory-mb` | Integer | `0` | 全部子进程的内存预算，单位 MiB。正数需配套启用 cgroup。 |
| `job-process-total-cpu-millis` | Integer | `0` | 全部子进程的 CPU 预算，单位毫核。正数需配套启用 cgroup。 |
| `job-process-max-concurrent-starts` | Integer | `0` | 从首个 Slot 预留到首次部署成功期间，允许并发启动的 JVM 数量。 |
| `job-process-max-slots` | Integer | `0` | 同一作业在本 Worker 上最多分配的 Slot 数。 |

**按作业指定堆内存**

在作业的 `env` 中设置正整数 `job.process.heap.mb`，单位为 MiB。下例中 Worker 默认堆大小为 512 MiB，允许申请的上限为 2048 MiB。此作业在每台参与执行的进程模式 Worker 上使用一个 `-Xmx1024m` 的 JVM，同一台 Worker 上的所有该作业 Slot 共享这个 JVM。线程模式忽略此选项。

```yaml
# seatunnel.yaml
seatunnel:
  engine:
    job-process-limit: 2
    job-process-heap-mb: 512
    job-process-max-heap-mb: 2048
```

```hocon
# job.conf
env {
  job.process.heap.mb = 1024
}
```

作业未指定时沿用各 Worker 的默认值。非零上限不能小于默认值。Master 会排除堆上限低于申请值的进程模式 Worker。例如，申请 2 GiB 的作业可使用上限为 4 GiB 的 Worker，不能使用上限为 1 GiB 的 Worker。Worker 在分配首个 Slot 时复核申请值，并固定本次运行在本机的堆大小和 IPC 预算。未启用 cgroup 时，负载保护按申请值或默认堆大小预留内存，直到采样反映实际用量。启用 cgroup 时，单进程内存限制必须大于堆上限，总预算按单进程内存限制扣减。

进程模式的 Worker 在 `seatunnel.logs.path` 下的 `seatunnel-job-process-<端口>/worker-<主机地址>` 目录保存本机启动记录。路径未设置或为空白时使用 `java.io.tmpdir`。主机地址经 URL 编码，同机不同地址的 Worker 可以使用相同端口。请确保目录可写，并在重启前后保持目录、地址和端口稳定。重启后，Worker 也会核对直接存放在端口目录下的旧记录，再开放新的进程容量。若无法确认旧进程已退出，请结合 Worker 日志、启动时间、启动标识和所属 cgroup 排查。不要删除仍在使用的记录或仅凭 PID 终止进程。

恢复时，子进程在向 Master 请求状态前限制同时恢复的数据任务数，根据堆大小允许 1 到 8 个任务并行恢复。枚举器和提交器可独立初始化。请为单份最大状态及序列化副本预留足够内存。

**进程模式下的 Worker 保护**

同一作业在一台 Worker 上的第一个 Slot 预留一份子进程预算，后续 Slot 共享该预算。Master 对固定和动态 Slot 都先筛选，Worker 在发放 Slot 前复核。资源不足时优先改选其他 Worker，无可用节点时遵循现有调度策略，WAIT 模式下继续排队。只要进程仍然存活、仍需保留 Checkpoint 上下文或尚未确认清理完成，即使 Slot 已释放，该进程仍占用预算。

上述四项附加限制均为非负整数，零表示不施加该项限制。下面示例中 CPU 和内存各能容纳 12 个子进程，实际最多 10 个。请另行为操作系统、父 JVM、进程间通信和其他服务预留资源。子进程内存上限包含堆外开销。请按下文为每个 Worker 单独委派 cgroup 子树。启用负载保护或总预算后，若启动时该树下仍有上次遗留的作业进程，Worker 会等它们退出后再接收新分配。

```yaml
seatunnel:
  engine:
    job-process-limit: 10
    job-process-cgroup-root: /sys/fs/cgroup/seatunnel/jobs
    job-process-heap-mb: 3072
    job-process-memory-mb: 4096
    job-process-cpu-millis: 2000
    job-process-total-memory-mb: 49152
    job-process-total-cpu-millis: 24000
    job-process-max-concurrent-starts: 1
    worker-load-protection:
      enabled: true
      max-system-cpu-usage: 0.80
      max-system-memory-usage: 0.80
      max-jvm-heap-usage: 0.80
      max-disk-usage: 0.90
      min-available-memory-mb: 2048
```

负载保护默认关闭。示例使用各项默认比例，取值范围为 `(0, 1]`，另设 2048 MiB 可用内存余量，余量默认值为零。Worker 每 5 秒采样一次。系统或父进程 CPU、父 JVM 堆连续 3 次超限后暂停新增分配。系统或上级 cgroup 内存使用率、工作目录或已配置的日志目录所在磁盘使用率超限，或者一个采样间隔内累计 GC 达到 1 秒，立即暂停。连续 6 次低于恢复阈值后恢复，通常比触发阈值低 10 个百分点，磁盘低 5 个百分点。采样缺失或过期、IPC 积压、租约核验过慢以及可用内存不足也会单独限制新增分配。未启用 cgroup 时，Worker 按堆大小估算新进程的最低需求，直到首次部署成功后开始的新一轮采样完成才释放这笔预留。已有任务仍可续租、执行 Checkpoint 和停止。

启用负载保护后，即使没有可写的作业 cgroup，只要 JVM 能识别低于节点物理内存的容器上限，Worker 就会将容器纳入检查。Worker 比较节点、所在容器和已配置的各级 cgroup，取最小可用内存和最高内存使用率。配置作业 cgroup 根目录后，Worker 还会检查该目录和各级可见祖先中设有 CPU 配额的组。Worker 用两次心跳之间的 `cpu.stat` 用量增量除以 `cpu.max` 在这段时间内允许的 CPU 时间，再与 JVM 提供的负载比较，取最高值。在 Kubernetes 中，Worker 和子进程通常共享 Worker 所在容器的资源限额。`SYSTEM_LOAD` 使用最近一次有效的保护采样上报 CPU 和内存。

每次启动新 JVM 前，Worker 都会重新读取内存，无需等待下一次心跳。对于有内存上限的容器和已配置的上级 cgroup，Worker 会比较显式配置的可用内存余量和 `max-system-memory-usage` 对应的安全余量，保留较大的一项。并发启动时，Worker 在同一把锁内逐个确认并扣减预算。如果分配 Slot 后内存减少，预算不足的部署会在启动 JVM 前失败。复用已有 JVM 的 Slot 不会重复预留进程预算。

没有独立作业 cgroup 时，按堆大小预留只能估算需求，无法限制堆外内存或阻止已有进程在检查后继续增长。请为这些开销保留余量。需要硬隔离时，须为每个作业配置独立的 cgroup 限制，并设置给 Worker 留足空间的作业总预算。

进程模式下，`GET /resource/workers` 的 `processAdmission` 字段以字符串值报告预留数量、剩余进程容量、累计拒绝次数、当前阻塞原因、Worker 实例标识和快照序号。有负载采样时，还会报告采样距生成快照的毫秒数。进程名额用完后，已有作业仍可在预算内申请 Slot。启用前应先升级 Master 和 Worker。请为内部通信保留 `__seatunnel.process.v1.` 属性前缀。

如果本机最多容纳 N 个作业 JVM，父进程应为双向 IPC 消息预留最多 N × 128 MiB 的缓冲空间，并考虑最多 N × 256 个在途请求。序列化、处理线程和线程栈需要另计。每个通道为续租和控制消息保留 8 个请求名额。

只有父 Worker 加入 Hazelcast。同一作业在同一台 Worker 上的所有 TaskGroup 共用一个子进程。作业分布到两台 Worker 时，会使用两个子进程。并行度决定并行任务数。例如，一条流水线有一个分片枚举器和三个并行 Source 任务组，四个任务组都分配到同一台 Worker 时，只启动一个子进程。

正数上限对该 Worker 上的所有作业生效。达到上限后，即使有空闲 Slot，Worker 也会在分配 Slot 时拒绝需要新进程的作业。规划资源时，除子进程堆内存总量外，还需为父进程、堆外内存、线程栈和插件缓冲区预留空间。这两个参数无法限制进程的常驻内存或 CPU。子进程继承 Worker 的操作系统用户身份和环境变量，请只使用可信插件。

子进程异常退出时，Worker 将该进程中的活跃任务组上报为失败，由 Zeta 按作业重试和 Checkpoint 策略恢复。所有 Worker 都需要能访问 Checkpoint 存储。Console 等非事务 Sink 可能重复输出上次成功快照后处理的数据。最后一个任务组退出后会释放子进程。父进程消失时，继承的管道关闭，子进程随之停止。

**最终检查点与故障恢复。** 线程模式和进程模式共用同一套恢复规则。最终检查点的完成通知开始前，作业仍按配置重试。通知开始后，Sink 可能已经提交。如果通知结果不确定，或通知已全部确认但 Worker 失联导致任务终态缺失，Zeta 会将作业标记为失败并停止自动重试。手动重启前请先核对 Sink 的提交结果，避免重复写入。

仅发生 Master 切换时，新 Master 会核对执行 ID，沿用已确认的最终检查点并等待原任务的终态。接管没有交接记录的旧版本作业时，仍沿用原恢复逻辑。

Master 在下发任务前将执行 ID 写入运行状态，接管后重放部署请求时沿用该 ID。恢复中的作业还在排队时，Worker 会重试终态上报。未保存执行 ID 的旧版任务仍可上报终态。

Worker 和作业 JVM 之间的通道在每个方向分别允许最多 16 个在途 Reader Barrier 和 8 个在途分片请求。达到上限后，新的同类请求会等待，枚举器仍能向 Reader 分配分片和发送事件。Worker 向作业 JVM 转发来自线程模式节点的调用时也适用这些限制。Checkpoint 恢复、完成和结束通知使用独立的有界队列，每个子 JVM 最多并发处理 16 个通知。

Worker 在解析本地连接器 JAR 路径前就将任务组标记为活跃，并在全局注册锁外启动新子 JVM，避免慢启动阻塞其他无关作业的租约续期。启动或解析期间收到取消请求时，Worker 会跳过任务下发；如果任务已经下发，Worker 会等本次部署成功后再发送取消请求。部署回执丢失时，Worker 会停止该作业的子 JVM，最多等待 15 秒确认进程退出和清理结果，再返回单次同步部署失败而不再额外排队重复的异步失败上报；异步状态上报同时携带部署的 `executionId`，避免迟到的旧失败覆盖新尝试或释放其 Slot。无法确认清理结果时，本机仍保留该进程的名额。阻塞任务在汇报终止状态前先完成 `close()` 清理，避免同进程还有其他任务组存活时旧 Sink 的 `close()` 与新尝试并发提交。子 JVM 从本次执行首次失败或取消时开始计时，允许任务组用 30 秒完成本地清理。重复取消不会延长期限。清理结束后，交付终态和指标的时间不计入这 30 秒。仅收到失败通知不会提前释放槽位。如果到期后的下一次租约检查发现清理仍未完成，子 JVM 将退出。该作业在此 Worker 上的所有任务组都会停止，其他作业不受影响。正常结束（`FINISHED`）的任务组（例如空闲关闭的无界 Reader）会保留到显式 `CleanTaskGroupContextOperation` 清理后再退出子 JVM，以承接后续 Checkpoint 回调；同时 Worker 侧在子 JVM 退出后仍保留每个任务组最后一次上报的指标快照直至清理或重试，避免历史指标丢失。

子进程因终止或清理停止时，Worker 先请求子 JVM 正常退出，为关闭钩子预留 3 秒，超时再强制终止。失败或取消时，Worker 等待 JVM 退出，并在启用 cgroup 时确认组内已无进程，再上报最后一个任务组的终止状态。仍在执行的任务失去 Slot 后，子进程无法继续续租，Master 和 Worker 同进程部署时也遵守这一规则。已正常结束并保留用于处理 Checkpoint 回调的任务组无需持有 Slot。

子进程通过继承的标准输入接收请求。响应与 JVM 启动时的 GC 日志、线程转储等诊断输出分开传输。Linux 和 macOS 需要 `/bin/sh`，并且能通过 `/proc/self/fd/3` 或 `/dev/fd/3` 访问响应管道。Windows 需要允许每个子进程建立一条本机回环连接。Worker 在回环地址上临时监听一个动态端口，通过继承的管道下发端口和一次性令牌，校验令牌后才读取响应。Windows 启动命令过长时，Java 启动器从临时参数文件读取类路径，Worker 需要可写的 JVM 临时目录。

子进程需要定期收到 Worker 的确认才能继续写入。Master 在其他节点时，Worker 通过单次合并的批量归属查询（`CheckTaskGroupOwnershipOperation`）向 Master 核对当前全部活跃任务组，每台 Worker 同一时刻最多只有一个在途物理 RPC，且新到达的续期不会复用旧批次的响应。部署和续租时，远端 Master 同时核对 Worker 地址与 Slot 分配序号。同一任务组在同一 Worker 上重新分配后，旧序号无法续租。已完成的任务组保留原序号以处理晚到的 Checkpoint 回调，无需继续占用 Slot。调用方按各自租约超时独立失败，不会在底层传输尚未结束时发起并发重叠的物理 RPC。每个任务组返回三态结果（`OWNED`、`REVOKED`、`RETRYABLE`）：Master 切换恢复期间或单作业瞬时查询异常返回 `RETRYABLE`，子进程不会据此续期但可在剩余租约内重试；确认被撤销返回 `REVOKED` 并立即终止子进程。两个期限都从上次确认成功的请求发出时算起。连续 5 秒未能续期，子进程会在下述检查点阻塞新操作。只有在写入期限到达后重新发起并通过归属检查，才能继续执行。跨过写入期限才到达的旧回复会被丢弃。连续 15 秒未能续期，子进程退出。两个期限均不超过 Worker 的 Hazelcast 心跳超时的一半，因此心跳超时较短时可能没有恢复窗口。与 Worker 的通信管道断开时，子进程仍会立即退出。生产使用进程模式时，建议采用 Master / Worker 分离部署（3 节点以上 Master）。Master、Worker 和子 JVM 应使用同一发行包。

进程暂停后恢复时，子进程在写入、刷新、提交、恢复提交和中止操作前再次检查有效期。该检查无法撤回已进入连接器的写入、外部辅助进程的操作或在途的数据库请求，也无法仲裁两个独立的 Master（或默认混合角色下被隔离的少数派原 Master）。恢复时可能重放最近一次成功检查点之后的数据。若目标端不能容忍重复写入，需使用事务、幂等写入或由目标端拒绝旧实例的请求。

此模式仅供测试。本地控制通道每个方向最多允许 256 个在途请求（普通请求上限 184、Checkpoint 回调与主节点确认预留 64、租约与控制命令预留 8）。失败通知与终态各有一个专用槽。子 JVM 将终态和最终指标一起交给 Worker，Worker 在本机确认接收后再上报 Master。如果消息编码后连同帧头超过协商的单帧上限（最高 64 MiB），子 JVM 仍上报真实任务状态，但无法交付该份指标。此时最近可用的样本可能不完整。

Worker 在同一作业首次申请 Slot 时预留一条通道的容量。启动时双方协商单帧上限 F，范围为 4 至 64 MiB。每个方向给普通请求 F/2、Checkpoint 消息 F、大回复和终态超出首段的部分合计 F、控制消息和小回复合计 1 MiB。双向加上解码与排队余量，每条通道预算为 7F + 2 MiB，按需分配。Worker 将一半堆内存按进程容量分摊，不足最低额度时减少可接纳的作业数。子 JVM 至多用四分之三的堆计算预算。例如，192 MiB 的子 JVM 最多能接收含帧头 20 MiB 的 Checkpoint 消息，Worker 端额度更低时以较低值为准。

每传输 64 KiB，大消息允许独立小消息先通过。接收端仅交付完整消息。请求占用的字节预算在对端释放消息后归还。同一方向的嵌套请求共享该预算。Reader 将恢复分片交还给枚举器、枚举器向 Reader 分配分片时，都与 Checkpoint 消息共享协商后的预算。这些请求最多可等待 5 秒以获取可用预算。请为序列化开销和并发消息留出空间。同时运行 N 个作业子 JVM 时，双向排队的编码数据上限合计为 N × 322 MiB，另需考虑序列化开销、处理器内存和线程栈。单个请求超限只会使该请求失败。请求超时时间为 60 秒，超时本身无法证明对端未受理。管道断开或持续无法排空会导致该作业的子 JVM 退出。上线前需验证实际插件、状态大小和恢复行为。回退时先排空 Worker 上的作业，删除 cgroup、进程预算及负载保护配置，将 `job-process-limit` 设为 `0`，再重启 Worker。

使用 MySQL CDC 写入 JDBC 时，请先确认目标端的事务模式。初始快照中断时，非 XA 写入可能已经提交部分数据。重新读取快照时，源表中已删除的主键不会再出现，仅靠主键更新可能在目标端留下多余记录。恢复前请先对账。如需事务恢复，请结合实际数据库和驱动验证 [JDBC XA 配置](../../connectors/sink/Jdbc.md)，并覆盖首个 Checkpoint 完成前发生故障的场景。

#### 可选的 Linux cgroup v2 硬限制

管理员需要为每台 Worker 委派独立可写的子树，在其 `cgroup.subtree_control` 中启用 `cpu` 和 `memory`，并将父 JVM 放在单独的叶子组。Worker 需要有权限创建、删除子组，写入下述限额，使用 `cgroup.kill`，以及在组间迁移进程。迁移还需要对共同祖先的 `cgroup.procs` 有写权限。引擎不会挂载文件系统或启用控制器。容器内只有只读挂载时无法使用此功能。

```yaml
seatunnel:
  engine:
    job-process-limit: 2
    job-process-heap-mb: 512
    job-process-cgroup-root: /sys/fs/cgroup/seatunnel/jobs
    job-process-cpu-millis: 500
    job-process-memory-mb: 1024
```

示例中每台 Worker 最多运行两个子进程。每个子进程每 100 毫秒最多使用 50 毫秒 CPU 时间（`cpu.max` 为 `50000 100000`），计入该组的内存上限为 1 GiB（`memory.max` 为 `1073741824`），包括堆外内存和文件页缓存。禁止使用交换空间（`memory.swap.max` 为 `0`）。容量规划要同时考虑两个子进程、父进程和操作系统，祖先组的上限仍然生效。插件与 Worker 使用相同身份，资源限制无法防范恶意插件。

三项配置需要同时设置，且进程数上限必须为正。参数非法会导致 Worker 初始化失败。内核缺少必要控制文件或拒绝迁移时，任务部署失败。启动器在启动 Java 前进入新建的 `seatunnel-<jobId>-<uuid>` 叶子组。可通过 `cgroup.procs` 核对 PID，通过 `cpu.stat` 查看节流，通过 `memory.events` 查看 OOM 计数。触发组内 OOM 时整组终止（`memory.oom.group` 为 `1`）。Worker 记录 OOM 事件，在进程退出时清理叶子组，等待组内进程退出期间最多重试清理 10 秒。作业重试时重新建组。清理失败时，Worker 保留进程名额，暂停新增 Slot 分配并报告 `job process cleanup failed`，在后续采样时重试删除空组。如果组内仍有进程或无法确认组内状态，请先检查日志中的路径和残留进程，再恢复作业。若 Worker 本身被强杀，作业 JVM 会检查自己是否仍属于启动时的叶子组，然后尝试终止组内所有进程，包括连接器的辅助进程。仍需服务管理器回收委派子树，尤其是两个 JVM 同时退出的情况。未启用 cgroup 时，需要单独监管连接器启动的外部进程。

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
