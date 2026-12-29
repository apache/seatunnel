---
sidebar_position: 6
title: Checkpoint 恢复
---

# Kubernetes Checkpoint 恢复

恢复时会创建新的 Kubernetes Job。从 checkpoint 恢复时分配新的 Zeta Job ID，从 savepoint 恢复时复用原 ID。当前版本不提供自动 Master 切换或 Job 自动重启。

## 选择存储

可以使用：

- 调用方持有的 PVC，挂载到 Master 的 `/opt/seatunnel/checkpoints`；
- HDFS；
- OSS、S3、COS 等原生 checkpoint storage 支持的对象存储。

:::note
远程存储不需要 `kubernetes.checkpoint-pvc`。镜像必须包含对应文件系统实现和依赖。
:::

## 使用 PVC

先创建 PVC：

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: seatunnel-checkpoints
  namespace: seatunnel-apps
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

部署配置增加：

```hocon
kubernetes.checkpoint-pvc = "seatunnel-checkpoints"
```

在运行时 ConfigMap 的 `seatunnel.yaml` 中配置原生存储：

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 5000
      timeout: 60000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          storage.type: hdfs
          fs.defaultFS: file:///
          namespace: /opt/seatunnel/checkpoints/orders/
```

:::caution
Provider 挂载 PVC 并配置应用元数据持久化。checkpoint 的存储类型和 namespace 由原生 checkpoint plugin 解释。Master 用户必须
具有卷目录写权限。application 不会删除该 PVC。
:::

## 使用远程存储

在运行时 ConfigMap 的 `seatunnel.yaml` 中配置完整 `seatunnel.engine.checkpoint.storage.plugin-config`。Application Mode 不解析 checkpoint URI，也不维护存储后端白名单。HDFS、OSS、S3、COS、endpoint 和认证配置参见 [Checkpoint Storage](../../../engines/zeta/checkpoint-storage.md)。

## 提交恢复作业

在原作业中启用周期 checkpoint，并保留提交时打印的 Zeta job ID：

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  checkpoint.retain-after-job-cancelled = true
}
```

确认原 application 已停止，并且存在已完成 checkpoint 后提交：

```bash
bin/seatunnel-application.sh submit --target kubernetes \
  --config job.conf --application-config kubernetes.conf \
  --restore-job-id PREVIOUS_JOB_ID
```

:::caution
新提交使用新的 job ID，并从历史 ID 的最新有效 checkpoint 恢复。找不到 checkpoint 时作业在
Master 上失败（此时 `submit` 命令早已返回），
不会静默从头执行。
:::

保持作业拓扑、Connector 版本、状态格式和并行度兼容。checkpoint 后产生的数据是否重放以及 Sink 交付保证取决于 Connector 语义。

## 按应用恢复并追加作业

首次提交时重复 `-c`。需要手动停止时，选择以下一种方式。

```bash
bin/seatunnel-application.sh stop -t kubernetes -a kubernetes.conf --id OLD_APP_ID
bin/seatunnel-application.sh stop -t kubernetes -a kubernetes.conf --id OLD_APP_ID --savepoint
```

普通 `stop` 与 `cancel` 一样删除应用，只能恢复到已有的持久化 checkpoint。
`stop --savepoint` 要求客户端能访问 Master Pod 的 Hazelcast 端口，且未结束的作业均处于 `RUNNING`。
各作业独立执行 savepoint，可能部分成功。用 `status --wait` 确认应用已结束后，再提交新应用。

```bash
bin/seatunnel-application.sh submit -t kubernetes -a kubernetes.conf \
  --restore-application-id OLD_APP_ID --add-config payments.conf
```

只恢复原作业时省略 `--add-config`。追加多个作业时重复这个参数。用同一份持久化存储和命名空间。
只有显式指定 `--restore-application-id` 时，Master 才读取旧应用的作业清单。新提交和按 `--restore-job-id` 恢复均不读取历史清单。
恢复前请确认原应用已停止。提交时不会查询旧 Kubernetes Job 或 Pod，即使这些资源已被清理也能恢复。

- 已完成的作业跳过。通过 savepoint 停止的作业复用原 Job ID，从 savepoint 恢复。
- 失败或取消的作业分配新 Job ID，按原 Job ID 加载最近的有效 checkpoint。
- 新增作业默认从头运行。Master 日志中可查看恢复后分配的 ID。缺少恢复记录或所需状态时应用失败。

:::caution
Master 将作业配置原文和 Job ID 按应用 ID 写入 `engine_application_job_plans`，并按应用 ID 和 Job ID 将成功结果写入 `engine_application_job_results`。
配置 `kubernetes.checkpoint-pvc` 时，应用默认在挂载目录下的 `imap/` 中启用 FileMapStore。已有的 MapStore 配置优先。
使用其他存储时，需在 Master 的 Hazelcast 配置中为这些 IMap 启用[持久化](../../../engines/zeta/state-storage-and-recovery.md)，并让前后两次部署使用同一存储命名空间与 `clusterName`。内存 IMap 会随集群退出而消失。

限制存储访问权限，并使用 `${VAR}` 引用 Secret。直接写入配置的凭据也会落盘。
:::
