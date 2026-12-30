---
sidebar_position: 6
---

# Deploy SeaTunnel Engine In Separated Cluster Mode

The Master service and Worker service of SeaTunnel Engine are separated, and each service is a separate process. The Master node is only responsible for job scheduling, RESTful API, task submission, etc., and the Imap data is only stored on the Master node. The Worker node is only responsible for the execution of tasks and does not participate in the election to become the master nor stores Imap data.

Among all the Master nodes, only one Master node works at the same time, and the other Master nodes are in the standby state. When the current Master node fails or the heartbeat times out, a new Master Active node will be elected from the other Master nodes.

This is the most recommended usage method. In this mode, the load on the Master will be very low, and the Master has more resources for job scheduling, task fault tolerance index monitoring, and providing RESTful API services, etc., and will have higher stability. At the same time, the Worker node does not store Imap data. All Imap data is stored on the Master node. Even if the Worker node has a high load or crashes, it will not cause the Imap data to be redistributed.

## Minimum Deployment Configuration

The following table lists the minimum and HA-recommended node counts for each role in a separated cluster. Refer to the subsequent sections for detailed parameter descriptions.

**Node Requirements**

| Role | Minimum Count | Recommended (HA) | Description |
|------|---------------|------------------|-------------|
| Master | 1 | 2 | Responsible for scheduling and IMap data storage. |
| Worker | 1 | 2+ | Responsible for task execution. |

:::tip

A single Master node can start and run normally, but provides no high availability. For HA, deploy at least 2 Master nodes: the default `backup-count: 1` requires at least 2 Master nodes to place IMap backup replicas. Without a second Master, a single Master failure will leave the cluster unable to recover.

:::

## 1. Download

[Download And Make SeaTunnel Installation Package](download-seatunnel.md)

## 2. Configure SEATUNNEL_HOME

You can configure `SEATUNNEL_HOME` by adding the `/etc/profile.d/seatunnel.sh` file. The content of `/etc/profile.d/seatunnel.sh` is as follows:

```
export SEATUNNEL_HOME=${seatunnel install path}
export PATH=$PATH:$SEATUNNEL_HOME/bin
```

## 3. Configure JVM Options For Master Nodes

The JVM parameters of the Master node are configured in the `$SEATUNNEL_HOME/config/jvm_master_options` file.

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

The JVM parameters of the Worker node are configured in the `$SEATUNNEL_HOME/config/jvm_worker_options` file.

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

The examples above use a 16 GB JVM heap. For large-scale data processing, a 32 GB JVM heap is recommended.

## 4. Configure SeaTunnel Engine

SeaTunnel Engine provides many functions and needs to be configured in `seatunnel.yaml`.

### 4.1 Setting the backup number of data in Imap (this parameter is not effective on the Worker node)

SeaTunnel Engine implements cluster management based on [Hazelcast IMDG](https://docs.hazelcast.com/imdg/4.1/). The status data of the cluster (job running status, resource status) is stored in [Hazelcast IMap](https://docs.hazelcast.com/imdg/4.1/data-structures/map). The data stored in Hazelcast IMap will be distributed and stored on all nodes of the cluster. Hazelcast partitions the data stored in Imap. Each partition can specify the number of backups. Therefore, SeaTunnel Engine can achieve cluster HA without using other services (such as zookeeper).

The `backup count` is a parameter that defines the number of synchronous backups. For example, if it is set to 1, the backup of the partition will be placed on one other member. If it is set to 2, it will be placed on two other members.

We recommend that the value of `backup-count` be `max(1, min(5, N/2))`. `N` is the number of Master nodes.

```yaml
seatunnel:
    engine:
        backup-count: 1
        # other configurations
```

:::tip

Since in the separated cluster mode, the Worker node does not store Imap data, the `backup-count` configuration of the Worker node is not effective. If the Master and Worker processes are started on the same machine, the Master and Worker will share the `seatunnel.yaml` configuration file. At this time, the Worker node service will ignore the `backup-count` configuration.

:::

### 4.2 Slot configuration (this parameter is not effective on the Master node)

The number of Slots determines the number of task groups that can be run in parallel on the cluster node. The number of Slots required by a task is formulated as N = 2 + P (parallelism configured by the task). By default, the number of Slots of SeaTunnel Engine is dynamic, that is, there is no limit on the number.
We recommend that the number of slots be set to twice the number of CPU cores on the node, it's a default value when `dynamic-slot` is set to false and not set `slot-num`.

The configuration of dynamic slot number (default) is as follows:

```yaml
seatunnel:
    engine:
        slot-service:
            dynamic-slot: true
        # other configurations
```

The configuration of static slot number is as follows:

```yaml
seatunnel:
    engine:
        slot-service:
            dynamic-slot: false
            slot-num: 20
```

:::tip

Since in the separated cluster mode, the Master node does not run tasks, so the Master service will not start the Slot service, and the `slot-service` configuration of the Master node is not effective. If the Master and Worker processes are started on the same machine, the Master and Worker will share the `seatunnel.yaml` configuration file. At this time, the Master node service will ignore the `slot-service` configuration.

:::

### 4.3 Checkpoint Manager (This parameter is invalid on the Worker node)

Just like Flink, the SeaTunnel Engine supports the Chandy–Lamport algorithm. Therefore, data synchronization without data loss and duplication can be achieved.

**interval**

The interval between two checkpoints, in milliseconds. If the `checkpoint.interval` parameter is configured in the `env` of the job configuration file, it will be subject to the setting in the job configuration file.

**timeout**

The timeout time of the checkpoint. If the checkpoint cannot be completed within the timeout time, it will trigger a checkpoint failure and the job fails. If the `checkpoint.timeout` parameter is configured in the `env` of the job configuration file, it will be subject to the setting in the job configuration file.


**min-pause**

The minimum pause (in milliseconds) between consecutive checkpoints. This ensures that checkpoints are not triggered too frequently.

Example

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

The checkpoint is a fault-tolerant recovery mechanism. This mechanism ensures that when the program is running, even if it suddenly encounters an exception, it can recover by itself. The checkpoints are triggered regularly, and when each checkpoint is performed, each Task will be required to report its own state information (such as which offset has been read when reading Kafka) to the checkpoint thread, which writes it into a distributed storage (or shared storage). When the task fails and then automatically recovers from fault tolerance, or when recovering a previously paused task through the seatunnel.sh -r instruction, the state information of the corresponding job will be loaded from the checkpoint storage, and the job will be recovered based on these state information.

If the number of nodes in the cluster is greater than 1, the checkpoint storage must be a distributed storage or a shared storage, so as to ensure that the task state information stored in it can still be loaded on another node after any node fails.

:::tip

The checkpoint configuration is only read by the Master service, and the Worker service will not read the checkpoint configuration. If the Master and Worker processes are started on the same machine, the Master and Worker will share the `seatunnel.yaml` configuration file, and at this time the Worker node service will ignore the `checkpoint` configuration.

:::

For information about checkpoint storage, you can view [checkpoint storage](checkpoint-storage.md).

### 4.4 History Job Expiry Configuration

The information of each completed job, such as status, counters, and error logs, is stored in an IMap object. As the number of running jobs increases, the memory will increase, and eventually the memory will overflow. Therefore, you can adjust the `history-job-expire-minutes` parameter to solve this problem. The time unit of this parameter is minutes. The default value is 1440 minutes, that is, one day.

Example

```yaml
seatunnel:
  engine:
    history-job-expire-minutes: 1440
```

SeaTunnel also retains terminal job state in distributed maps for a short time before removing it. This retention is controlled by `state-cleanup-delay-ms`, whose default value is `60000` milliseconds. Keeping the terminal tombstone briefly allows late asynchronous callbacks to observe an end state instead of a missing map entry. Setting it to `0` restores more aggressive cleanup but also narrows the protection window for terminal-state races.

```yaml
seatunnel:
  engine:
    state-cleanup-delay-ms: 60000
```

The `/system-monitoring-information` REST API asks every cluster member for its health metrics. All members share one deadline controlled by `health-metrics-timeout-seconds`, whose default value is `3` seconds. A member that does not answer within this deadline is reported with its address and a `timeout` marker instead of blocking the whole response, so the total latency of the API no longer grows with the number of unreachable members.

```yaml
seatunnel:
  engine:
    health-metrics-timeout-seconds: 3
```

### 4.5 Class Loader Cache Mode

This configuration mainly solves the problem of resource leakage caused by continuously creating and attempting to destroy class loaders.
If you encounter an exception related to metaspace space overflow, you can try to enable this configuration.
In order to reduce the frequency of creating class loaders, after enabling this configuration, SeaTunnel will not try to release the corresponding class loader when the job is completed, so that it can be used by subsequent jobs, that is to say, when not too many types of Source/Sink connector are used in the running job, it is more effective.
The default value is true.
Example

```yaml
seatunnel:
  engine:
    classloader-cache-mode: true
```

### 4.6 Persistence Configuration of IMap (This parameter is invalid on the Worker node)

:::tip

Since in the separated cluster mode, only the Master node stores IMap data and the Worker node does not store IMap data, the Worker service will not read this parameter item.

:::

In SeaTunnel, we use IMap (a distributed Map that can implement the writing and reading of data across nodes and processes. For detailed information, please refer to [hazelcast map](https://docs.hazelcast.com/imdg/4.2/data-structures/map)) to store the state of each task and its task, so that after the node where the task is located fails, the state information of the task before can be obtained on other nodes, thereby recovering the task and realizing the fault tolerance of the task.

By default, the information of IMap is only stored in the memory, and we can set the number of replicas of IMap data. For specific reference (4.1 Setting the number of backups of data in IMap), if the number of replicas is 2, it means that each data will be simultaneously stored in 2 different nodes. Once the node fails, the data in IMap will be automatically replenished to the set number of replicas on other nodes. But when all nodes are stopped, the data in IMap will be lost. When the cluster nodes are started again, all previously running tasks will be marked as failed and need to be recovered manually by the user through the seatunnel.sh -r instruction.

To solve this problem, we can persist the data in IMap to an external storage such as HDFS, OSS, etc. In this way, even if all nodes are stopped, the data in IMap will not be lost, and when the cluster nodes are started again, all previously running tasks will be automatically recovered.

The following describes how to use the MapStore persistence configuration. For detailed information, please refer to [hazelcast map](https://docs.hazelcast.com/imdg/4.2/data-structures/map)

**type**

The type of IMap persistence. Currently, only `hdfs` is supported.

**namespace**

It is used to distinguish the data storage locations of different businesses, such as the OSS bucket name.

**clusterName**

This parameter is mainly used for cluster isolation. We can use it to distinguish different clusters, such as cluster1, cluster2, which is also used to distinguish different businesses.

**fs.defaultFS**

We use the hdfs api to read and write files, so providing the hdfs configuration is required for using this storage.

If you use HDFS, you can configure it like this:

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

If there is no HDFS and your cluster has only one node, you can configure it like this to use local files:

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

Note: `engine_runningJobMetrics` stores high-frequency runtime metrics snapshots and
`engine_checkpoint_monitor` stores the checkpoint overview and history served by the REST API.
Both are intentionally excluded from persistent IMAP storage even when `map.engine*` uses
`map-store`. This avoids excessive WAL growth for observability-only state. After an engine
restart, running-job metrics are rebuilt from subsequent reports and the checkpoint overview and
history start again from the next checkpoint, instead of continuing from the pre-restart state.

If you use OSS, you can configure it like this:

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

To use OSS credentials from environment variables, remove `fs.oss.accessKeyId` and
`fs.oss.accessKeySecret` and add:

```yaml
        fs.oss.credentials.provider: com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider
```

The provider reads `OSS_ACCESS_KEY_ID` and `OSS_ACCESS_KEY_SECRET`, plus optional
`OSS_SESSION_TOKEN`.

Notice: When using OSS, make sure that the following jars are in the lib directory.

The `seatunnel-shade-hadoop3-uber` JAR comes from the [Apache SeaTunnel Shade](https://github.com/apache/seatunnel-shade) project, which provides a shaded (package-relocated) version of the Hadoop client. All third-party classes are relocated under `org.apache.seatunnel.shade.*` to avoid classpath conflicts with SeaTunnel's own dependencies. Use the Hadoop Uber JAR bundled in the SeaTunnel distribution's `lib/` directory.

```
aliyun-sdk-oss-3.4.1.jar
hadoop-aliyun-3.1.4.jar
jdom-1.1.jar
netty-buffer-4.1.89.Final.jar
netty-common-4.1.89.Final.jar
seatunnel-shade-hadoop3-uber-*.jar
```

It is possible to utilize S3 for IMAP storage. 

The S3 configuration properties follow the Hadoop S3A filesystem (Native S3) standard. Specifically, we utilize the fs.s3a.access.key and fs.s3a.secret.key properties to ensure compatibility with existing Hadoop-based ecosystems.

If you would like to use S3 compatible storage such as Minio, you can configure it like this:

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

For environment-variable credentials, remove `fs.s3a.access.key` and `fs.s3a.secret.key` and use
`fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider`.
The provider reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, plus optional
`AWS_SESSION_TOKEN`.

Notice: When using S3, make sure that the following jars are in the lib directory.

Both JARs come from the [Apache SeaTunnel Shade](https://github.com/apache/seatunnel-shade) project:
- `seatunnel-shade-hadoop3-uber` — shaded Hadoop client with relocated packages
- `seatunnel-shade-hadoop-aws` — shaded Hadoop AWS connector with relocated packages

Use the Hadoop Uber JAR bundled in the SeaTunnel distribution's `lib/` directory.

```
seatunnel-shade-hadoop3-uber-*.jar
seatunnel-shade-hadoop-aws-${seatunnel.shade.hadoop-aws.version}-${seatunnel.shade.version}.jar
```

If you use GCS, you can configure it like this:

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
        # optional, Application Default Credentials (e.g. GKE Workload Identity) are used when absent
        fs.gs.auth.service.account.json.keyfile: /path/to/service-account-key.json
```

Notice: The IMap WAL writer rewrites its current object on every update (the same as for S3 and OSS), and GCS allows about one write per second to the same object name. GCS IMap persistence is therefore best suited to low or moderate IMap update rates.

Notice: When using GCS, make sure that the following jars are in the lib directory.

```
gcs-connector-hadoop3-2.2.33-shaded.jar
seatunnel-shade-hadoop3-uber-*.jar
```

### 4.7 Job Scheduling Strategy

When resources are insufficient, the job scheduling strategy can be configured in the following two modes:

1. `WAIT`: Wait for resources to be available.

2. `REJECT`: Reject the job, default value.

Example

```yaml
seatunnel:
  engine:
    job-schedule-strategy: WAIT
```
The `job-schedule-strategy` configuration is applied regardless of `dynamic-slot`. When resources are insufficient, `WAIT` keeps the job pending and retries the scheduling every 3 seconds, while `REJECT` fails the job immediately.


### 4.8 Coordinator Service

CoordinatorService responsible for the process of generating each job from a LogicalDag to an ExecutionDag,
and then to a PhysicalDag. It ultimately creates the JobMaster for the job to handle scheduling, execution, and state monitoring.

**core-thread-num**

The corePoolSize of seatunnel coordinator job's executor cached thread pool

**max-thread-num**

The maximum number of threads in the coordinator service executor (the `maximumPoolSize` of its thread pool). The default is `Integer.MAX_VALUE`.

Example

```yaml
seatunnel:
  engine:
    coordinator-service:
      core-thread-num: 30
      max-thread-num: 1000
```

### 4.9 Job Metrics Partition Count (This parameter is invalid on the Worker node)

A new configuration option JOB_METRICS_PARTITION_COUNT controls the number of partitions used to store running job metrics in Hazelcast IMap.

- Default: 1 (single key, backward compatible)

- Usage: Increase this value to distribute metrics across multiple partitions and reduce contention when many tasks update metrics concurrently.

Example:

```yaml
seatunnel:
  engine:
    job-metrics-partition-count: 4
```
This will distribute metrics across 4 partitions instead of using a single key.

Increasing the partition count provides significant benefits when the number of tasks exceeds approximately 20,000.
As a practical guideline, a partition count of around 1,000–2,000 tends to offer the best balance between reducing lock contention and minimizing overhead.
It is recommended to start with this value and then adjust based on your cluster size and workload characteristics.

Note:
Increasing the partition count may improve concurrency under heavy contention,
but setting it too high can introduce additional overhead in distribution and merging, which can reduce overall performance.
The partition count should be configured before starting a job. 
Changing the partition count after a job has started may result in metric key mismatches, so it is recommended to restart Seatunnel after modifying this option.

## 5. Configuring SeaTunnel Engine Network Services

All network-related configurations of the SeaTunnel Engine are in the `hazelcast-master.yaml` and `hazelcast-worker.yaml` files.

### 5.1 cluster-name

SeaTunnel Engine nodes use the `cluster-name` to determine whether another node is in the same cluster as themselves. If the cluster names between two nodes are different, the SeaTunnel Engine will reject service requests.

### 5.2 network

Based on [Hazelcast](https://docs.hazelcast.com/imdg/4.1/clusters/discovery-mechanisms), a SeaTunnel Engine cluster is a network composed of cluster members running the SeaTunnel Engine server. Cluster members automatically join together to form a cluster. This automatic joining is through the various discovery mechanisms used by cluster members to discover each other.

Please note that after the cluster is formed, the communication between cluster members is always through TCP/IP regardless of the discovery mechanism used.

The SeaTunnel Engine uses the following discovery mechanisms.

#### tcp-ip

You can configure the SeaTunnel Engine as a complete TCP/IP cluster. For configuration details, please refer to the [Discovering Members by TCP section](tcp.md).

In the separated cluster mode, the Master and Worker services use different ports.

Master node network configuration `hazelcast-master.yaml`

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

Worker node network configuration `hazelcast-worker.yaml`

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

TCP is the way we recommend to use in a standalone SeaTunnel Engine cluster.

On the other hand, Hazelcast provides some other service discovery methods. For details, please refer to [hazelcast network](https://docs.hazelcast.com/imdg/4.1/clusters/setting-up-clusters).

## 6. Starting the SeaTunnel Engine Master Node

It can be started using the `-d` parameter through the daemon.

```shell
mkdir -p $SEATUNNEL_HOME/logs
./bin/seatunnel-cluster.sh -d -r master
```

The logs will be written to `$SEATUNNEL_HOME/logs/seatunnel-engine-master.log`.

## 7. Starting The SeaTunnel Engine Worker Node

It can be started using the `-d` parameter through the daemon.

```shell
mkdir -p $SEATUNNEL_HOME/logs
./bin/seatunnel-cluster.sh -d -r worker
```

The logs will be written to `$SEATUNNEL_HOME/logs/seatunnel-engine-worker.log`.

> A Worker started before any Master will keep retrying the configured master addresses for up to
> `hazelcast.max.join.seconds` (default 300s) and log `This lite member cannot assume the master
> role ...` while waiting.

### Optional job processes on a worker (experimental)

Workers run tasks in threads by default. To evaluate crash isolation on a test cluster, set the
following options under `seatunnel.engine` in each worker's `seatunnel.yaml` and restart the workers.

```yaml
seatunnel:
  engine:
    job-process-limit: 2
    job-process-heap-mb: 512
```

| Option | Type | Default | Effect |
| --- | --- | --- | --- |
| `job-process-limit` | Integer | `0` | Maximum live job JVMs per worker. Zero keeps thread execution. Negative values are invalid. |
| `job-process-heap-mb` | Integer | `512` | Positive maximum Java heap in MiB per child JVM (`-Xmx`). |
| `job-process-max-heap-mb` | Integer | `0` | Maximum job heap request in MiB. Zero uses `job-process-heap-mb`. |
| `job-process-cgroup-root` | String | `""` | Absolute path to a delegated Linux cgroup v2 subtree. Empty disables hard limits. |
| `job-process-cpu-millis` | Integer | `0` | CPU quota per child in millicores. Use at least 10 when enabled. |
| `job-process-memory-mb` | Integer | `0` | Memory ceiling per child in MiB. Must exceed the configured heap when enabled. |
| `job-process-total-memory-mb` | Integer | `0` | Total child memory budget in MiB. Requires the cgroup settings when positive. |
| `job-process-total-cpu-millis` | Integer | `0` | Total child CPU budget in millicores. Requires the cgroup settings when positive. |
| `job-process-max-concurrent-starts` | Integer | `0` | Limit cold starts from slot reservation to the first successful deployment. |
| `job-process-max-slots` | Integer | `0` | Maximum assigned slots per job on this worker. |

**Per-job heap**

Set `job.process.heap.mb` in the job's `env` to request a positive integer number of MiB.
For example, on workers with a 512 MiB default and a 2048 MiB ceiling, the following job
uses `-Xmx1024m` on each participating process worker. All of its slots on that worker
share the same JVM. Thread workers ignore this option.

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

Omit the job option to use each worker's default. A nonzero ceiling must be at least the default.
The master excludes process workers whose ceiling is below the requested heap. For example,
a 2 GiB job can use a worker with a 4 GiB ceiling but cannot use one with a 1 GiB ceiling.
The worker checks the request again when it grants the first slot. That reservation fixes the
heap and IPC budget for the job run on this worker. Without cgroups, load protection reserves
the requested or default heap until it can sample the process. With cgroups, the per-process
memory limit must exceed the ceiling and the full memory limit counts against the total budget.

The Worker keeps local launch records in `seatunnel-job-process-<port>/worker-<host>`
under `seatunnel.logs.path`. An unset or blank path falls back to `java.io.tmpdir`.
The host is URL-encoded so Workers on different addresses can share a port. Keep the
directory writable and the address and port stable across restarts. Before granting new
process capacity, the Worker also checks old records directly under the port directory.
If a record cannot be verified, check the Worker log, child start time,
launch identifier and any assigned cgroup before intervening. Do not clear live records or
terminate a process based on its PID alone.

During recovery, each child limits concurrent data task restores before asking the master for
state. The limit is one to eight tasks depending on heap size. Enumerators and committers can
initialize independently. Allow room for the largest individual state and its serialized copies.

**Worker admission for isolated jobs**

The first slot for a job reserves one process on that worker. Sibling slots share it.
The master filters both fixed and dynamic slots. The worker checks again before granting a slot.
When a worker cannot accept a job, the master can select another worker. If none qualify,
the existing scheduling policy applies (WAIT keeps the job pending). A released slot does
not free a running JVM or a retained checkpoint context. Unconfirmed cleanup keeps its charge.

The four additional limits above accept non-negative integers. Zero disables that extra
limit. The example allows at most ten jobs because both aggregate budgets fit twelve children.
Budget separately for the OS, parent JVM, IPC and other services. A cgroup memory limit
covers more than the Java heap. Delegate a separate subtree to each worker as described below.
With aggregate budgets or load protection enabled, allocations wait for any previous job
processes found in that subtree at startup to exit.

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

Load protection defaults to disabled. The example shows the default fractions (range
`(0, 1]`) and an additional 2048 MiB free-memory reserve (default zero). The worker
samples every five seconds. Three consecutive high system or process CPU or heap samples
pause new grants. High system or ancestor cgroup memory use, high disk use in the working directory
or the configured log directory and at least one second of GC per interval pause grants immediately. Six healthy samples
below the recovery thresholds (normally ten percentage points lower, five for disk)
restore admission. Missing or stale samples, IPC pressure, slow lease checks or insufficient
memory can independently block admission. Without cgroups the heap check for a new JVM is
only an estimate. The worker holds the heap reservation until a memory sample taken after the first
successful deployment accounts for the new JVM. Existing jobs can still renew leases, checkpoint and stop.

With protection enabled, a container-aware JVM can report a lower memory limit than
the node even without a writable job cgroup. The worker uses the smallest available
memory and highest memory utilization across the node, this container and any
configured cgroup ancestors. When a job cgroup root is configured, the worker
also checks CPU usage at that root and each visible ancestor with a finite CPU quota.
It compares the change in `cpu.stat` usage between heartbeats with the CPU time allowed
by `cpu.max` and uses the highest load across these groups and the JVM readings.
In Kubernetes, the worker and its children normally
share the worker container's limits. `SYSTEM_LOAD` uses the latest valid protection
sample for both CPU and memory.

Before starting each JVM the worker refreshes memory without waiting for the next
heartbeat. For a finite container or configured ancestor limit, it reserves the larger
of the explicit free-memory reserve and the margin implied by `max-system-memory-usage`.
Concurrent launches commit against this budget under the worker lock. If memory drops
after slot assignment, a deployment that no longer fits fails before its JVM starts.
A sibling slot in an existing JVM does not require a second process reservation.

Without per-job cgroups, the heap reservation is an estimate. It cannot cap native memory
or prevent existing processes from growing after the check. Size the reserve for these
costs. Use delegated per-job limits and a total budget that leaves room for the worker
when you need enforced isolation.

`GET /resource/workers` includes `processAdmission` for process workers. Its string values
show reserved jobs, available process capacity, cumulative slot rejections and a blocking
reason when applicable. Use the worker ID and snapshot sequence to identify a report.
The sample age in milliseconds is present when a load sample is available. A full worker may still accept a sibling slot. Upgrade the master
and workers before enabling admission. Reserve the `__seatunnel.process.v1.` attribute
prefix for internal use.

Only the worker joins Hazelcast. All task groups for a job on that worker share a child JVM.
A job placed on two workers uses two children. Parallelism controls the number of parallel tasks.
For example, a pipeline with a split enumerator and three parallel source groups can use one JVM
when all four groups run on one worker.

A positive limit applies to every job placed on that worker. The worker rejects a new job at slot allocation
when the limit is reached, even when slots are free. Allow for the parent heap, native memory, thread stacks
and plugin buffers in addition to the sum of the child heaps. These options do not cap resident
memory or CPU. Use trusted plugins only. Children inherit the worker's OS identity and environment.

An unexpected child exit fails its active groups. Zeta applies the configured job retry and
checkpoint policy. Keep checkpoint storage accessible to every worker. Non-transactional sinks
such as Console can replay output after the last completed checkpoint. The last group exiting
releases its JVM. Loss of the parent closes the inherited pipe and stops the child.

**Final checkpoint recovery.** Thread and process execution follow the same retry policy.
Configured retries apply until the Master begins sending final checkpoint completion
notifications. A sink may commit as soon as it receives a notification. If the outcome is
uncertain, or if a Worker disappears after all notifications succeed but before reporting
a terminal task state, Zeta fails the job without retrying it. Check the sink for committed
data before restarting the job manually.

If only the Master changes, the new Master matches execution IDs, reuses the confirmed final
checkpoint and waits for the original tasks to finish. Jobs taken over from older versions
without a handover record retain their existing recovery behavior.

The worker marks a task group active before resolving local connector JARs, and launches new
child JVMs outside its global registry lock so a slow launch cannot stall unrelated jobs'
leases. Cancellation during launch or lookup prevents dispatch. After dispatch, cancellation waits
for the same deployment's acknowledgement. A missing deploy reply stops the job JVM and waits up
to 15 seconds for exit and cleanup before returning a single synchronous failure without queuing a
duplicate asynchronous failure for that deployment; delayed process status reports also carry the
deployment's execution ID so stale failures cannot mutate or release a replacement attempt's slot.
The master records the execution ID in the running job state before dispatch and restores it
when rebuilding the plan. Replaying an in-flight deployment after takeover uses the same ID.
The worker retries terminal reports while the restored job waits for scheduling.
A legacy task with no saved ID can still report its terminal state.
Each end of the worker–job JVM channel allows up to 16 reader barriers and 8 split requests
in flight at a time. A reader waits for a permit before sending another request. The enumerator
can still assign splits and exchange events while these requests are pending. These limits also
apply when the worker forwards calls from a thread-mode peer to a job JVM.
Checkpoint restore, completion and end notifications
use a separate bounded queue with up to 16 concurrent handlers per child.
An unconfirmed cleanup keeps the local reservation. Blocking tasks complete fallback `close()`
before reporting terminal status, so a non-last group cannot leave an old sink `close()` racing
with a replacement while a sibling keeps the JVM alive.
The child JVM gives each execution 30 seconds to finish local cleanup after the first failure
or cancellation. Repeated cancellation does not restart the clock. Once cleanup completes, time
spent delivering the result and metrics does not count against this limit. A failed task does
not release its slot until the worker can account for the execution. If cleanup is still stuck
at the next lease check after the deadline, the child stops all groups of that job on this
worker. Other jobs keep running.
Normally finished task groups (such as an
idle-closed unbounded reader) stay retained for late checkpoint callbacks until explicit
`CleanTaskGroupContextOperation` cleanup retires the last retained group, and the worker retains
the last reported metrics snapshot per task group across JVM exit until cleanup or retry. When the
child stops on termination or cleanup, the worker requests normal JVM shutdown and allows three
seconds for shutdown hooks before forcing exit, reporting final failed/canceled state after JVM
exit and, when enabled, confirmation that the cgroup is empty. Releasing the slot of a
still-running task revokes its process lease even when the worker also hosts the master.
Finished groups retained for checkpoint callbacks do not need a live slot.

The child reads requests from its inherited standard input. Replies are separate from JVM
diagnostics, including startup GC logs and thread dumps. Linux and macOS require `/bin/sh`
and a pipe accessible at `/proc/self/fd/3` or `/dev/fd/3`. On Windows, allow a local loopback
connection per child. The worker opens a temporary loopback listener on an ephemeral port
and passes the port and a single-use token through the inherited pipe. It checks the token
before reading any replies. For long Windows command lines the Java launcher reads the class path
from a temporary argument file. The worker needs a writable JVM temporary directory.

A child needs a fresh reply from its worker to keep writing. For a remote master the
worker coalesces ownership checks into at most one in-flight physical
`CheckTaskGroupOwnershipOperation` RPC per worker, grouping lookups per pipeline on the master
without reusing an older batch for new callers. For deployment and renewal, the master checks
both the worker address and the slot allocation sequence. Reassigning a task group to the same
worker under a different grant revokes the old claim. Finished groups keep the original sequence
for late checkpoint callbacks without occupying a slot. Individual callers expire independently on their
own lease deadline without launching an overlapping physical RPC while an earlier transport call is
still unresolved. Each task group receives a three-state outcome (`OWNED`, `REVOKED`, or
`RETRYABLE`): unresolved lookups during master-switch recovery or transient per-job errors return
`RETRYABLE` so the child never renews on unknown yet may retry within its remaining budget, while
confirmed revocations return `REVOKED` and halt the child immediately.
The child measures both deadlines from the start of the last confirmed request. After five
seconds without renewal it blocks new operations at the lease checks below. Only a successful
ownership check requested after the write deadline can resume them. A reply queued across the
deadline is discarded. At 15 seconds without renewal the child exits. Both deadlines are capped
at half the worker's Hazelcast heartbeat timeout, so short heartbeat timeouts can leave no
recovery window. Loss of the worker pipe still terminates the child immediately.
In production, prefer separated master/worker roles (three or more masters) and run matching
releases on masters, workers and job JVMs.

The child checks its deadline again before entering sink writes, flushes, commits, restore commits
and aborts after a pause.
This cannot revoke writes already inside a connector, external helpers or in-flight database
requests. It also cannot arbitrate between independent masters (or an isolated minority original
master in hybrid role). Recovery can replay rows
after the last completed checkpoint. Use sink-side transactions, idempotent writes or a
destination that rejects stale writers when duplicate effects are unacceptable.

Use this mode only for testing. Each direction of the local control channel allows up to
256 pending requests (`184` ordinary, `64` reserved for checkpoint callbacks and master
acknowledgements, and `8` reserved for lease and control commands). Failure notices and terminal
results each have a dedicated slot. The child sends the result and final metrics together. The
worker acknowledges them locally before reporting to the master. If the encoded message exceeds
the negotiated frame limit (at most 64 MiB) including its header, the child reports the actual task state without the oversized
sample. The last available sample may be incomplete.

The worker reserves channel capacity once per local job, starting with its first slot.
At startup the two JVMs agree on a frame limit F of 4 to 64 MiB. Each direction allows
F/2 for ordinary requests, F for checkpoint messages, another F shared by large replies and
terminal overflow, and 1 MiB for control traffic and small replies. Both directions together
plus headroom for decoding and queued work cost 7F + 2 MiB per channel. This is a reservation,
not an upfront allocation. The worker divides half its heap across its process capacity.
If a channel would fall below the minimum, fewer jobs can start. A child allows up to three
quarters of its heap for this calculation. For example, a 192 MiB child supports at most
20 MiB per checkpoint message, including the header. The worker can lower that limit further.
A large message gives independent small messages a chance to pass at 64 KiB boundaries.
Only complete messages are delivered. Each request retains its byte allowance until the peer
releases the message. Nested requests in the same direction share that budget.
Returning restored source splits to the enumerator and assigning splits to readers use
the negotiated checkpoint budget. These requests can wait up to five seconds for
available bytes. Allow room for serialization overhead and concurrent messages.
For a capacity of N job JVMs, allow for up to N × 322 MiB
of worst-case queued IPC payloads across both directions and N × 256 pending parent requests,
excluding serialization overhead, handler memory and thread stacks. Exceeding an individual
request's byte limit or class byte budget fails only that request while keeping the channel
open. A request times out after 60 seconds. A timeout alone does not prove that the peer
rejected the request. Loss of the pipe or persistent failure to drain it stops the job JVM.
Validate your plugins, state sizes and restore behavior before rollout.
To revert, drain workers, remove the cgroup, admission and load protection settings, set `job-process-limit` to `0` and restart.

For MySQL CDC into JDBC, check the sink's transaction mode before testing recovery.
If a failure interrupts the initial snapshot, a non-XA sink may already have committed
rows. A new snapshot omits keys deleted in the meantime, so primary-key upserts alone
can leave stale rows. Reconcile the target before resuming. For transactional recovery,
test the [JDBC XA settings](../../connectors/sink/Jdbc.md) with your database and driver,
including a failure before the first completed checkpoint.

#### Optional Linux cgroup v2 limits

Use a dedicated, writable subtree for each worker. An administrator must enable `cpu` and
`memory` in its `cgroup.subtree_control` and keep the parent JVM in a separate leaf.
The worker needs permission to create and remove child cgroups, set the limits below, use
`cgroup.kill` and move processes between leaves, including write access to `cgroup.procs`
at their common ancestor. The engine does not mount filesystems or enable controllers.
A read-only container mount is insufficient.

```yaml
seatunnel:
  engine:
    job-process-limit: 2
    job-process-heap-mb: 512
    job-process-cgroup-root: /sys/fs/cgroup/seatunnel/jobs
    job-process-cpu-millis: 500
    job-process-memory-mb: 1024
```

The example permits two children per worker. Each can use 50 ms of CPU per 100 ms period
(`cpu.max` = `50000 100000`) and 1 GiB of charged memory (`memory.max` = `1073741824`),
including native allocations and page cache. Swap is disabled (`memory.swap.max` = `0`).
Budget for both children plus the worker and OS. Ancestor limits still apply.
These limits offer no protection from a malicious plugin running with worker permissions.

Configure all three settings together with a positive process limit. Invalid settings fail
worker initialization. Missing kernel controls or denied placement fail deployment.
The launcher moves into a new `seatunnel-<jobId>-<uuid>` leaf before starting Java.
Check the PID in `cgroup.procs`, throttling in `cpu.stat` and OOM kills in `memory.events`.
An OOM kills the group (`memory.oom.group` = `1`). The worker logs OOM events, removes the
leaf on exit and gives retries fresh limits. The worker retries removal for up to 10 seconds
while the group drains. On failure, the worker retains the reservation, pauses new slot grants
and reports `job process cleanup failed`. It retries deletion of the empty leaf on subsequent
sampling rounds. If the leaf stays populated or cannot be inspected, check the logged path and
remaining processes before resuming the job. If the worker disappears, the job JVM
checks that it still belongs to its original leaf and attempts to stop the entire group, including
connector helpers. The service manager must still reap the delegated subtree, especially if both
JVMs die together. Without cgroups, arrange separate supervision for external connector processes.

## 8. Submit And Manage Jobs

### 8.1 Submit Jobs With The SeaTunnel Engine Client

#### Installing The SeaTunnel Engine Client

##### Setting the `SEATUNNEL_HOME` the same as the server

You can configure the `SEATUNNEL_HOME` by adding the `/etc/profile.d/seatunnel.sh` file. The content of `/etc/profile.d/seatunnel.sh` is as follows:

```
export SEATUNNEL_HOME=${seatunnel install path}
export PATH=$PATH:$SEATUNNEL_HOME/bin
```

##### Configuring The SeaTunnel Engine Client

All configurations of the SeaTunnel Engine client are in the `hazelcast-client.yaml`.

**cluster-name**

The client must have the same `cluster-name` as the SeaTunnel Engine. Otherwise, the SeaTunnel Engine will reject the client's request.

**network**

All addresses of the SeaTunnel Engine Master nodes need to be added here.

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

#### Submitting And Managing Jobs

Now that the cluster has been deployed, you can complete the job submission and management through the following tutorial: [Submitting And Managing Jobs](user-command.md).

### 8.2 Submit Jobs With The REST API

The SeaTunnel Engine provides a REST API for submitting and managing jobs. For more information, please refer to [REST API V2](rest-api-v2.md)
