---
sidebar_position: 9
---

# 资源隔离

SeaTunnel支持对每个实例添加`tag`, 然后在提交任务时可以在配置文件中使用`tag_filter`来选择任务将要运行的节点.

## 配置

1. 更新`hazelcast.yaml`文件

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
              - localhost
        port:
          auto-increment: false
          port: 5801
      properties:
        hazelcast.invocation.max.retry.count: 20
        hazelcast.tcp.join.port.try.count: 30
        hazelcast.logging.type: log4j2
        hazelcast.operation.generic.thread.count: 50
      member-attributes:
        group:
          type: string
          value: platform
        team:
          type: string
          value: team1
    ```
    
    在这个配置中, 我们通过`member-attributes`设置了`group=platform, team=team1`这样两个`tag`

2. 在任务的配置中添加`tag_filter`来选择你需要运行该任务的节点

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  tag_filter {
    group = "platform"
    team = "team1"
  }
}
source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    schema = {
      fields {
        name = "string"
      }
    }
  }
}
transform {
}
sink {
  console {
    plugin_input="fake"
  }
}
```

    **注意:**
   - 当在任务的配置中, 没有添加`tag_filter`时, 会从所有节点中随机选择节点来运行任务.
   - 当`tag_filter`中存在多个过滤条件时, 会根据key存在以及value相等的全部匹配的节点, 当没有找到匹配的节点时, 会抛出 `NoEnoughResourceException`异常.

    ![img.png](../../../images/resource-isolation.png)

3. 更新运行中node的tags （可选）

    获取具体的使用信息，请参考 [更新运行节点的tags](rest-api-v2.md)


## Worker 分组

`tag` 需要在每个 Worker 上分别设置。Worker 分组是由 Master 管理的一组具名 Worker：作业指定一个分组后，只会运行在该分组的 Worker 上，并且可以在集群运行时在一个地方查看和修改所有分组。

Worker 分组默认关闭。关闭时，作业的调度方式与上文完全一致。

### 配置

1. 在每个 Worker 的 `seatunnel.yaml` 中设置固定的名称

    ```yaml
    seatunnel:
      engine:
        worker-name: worker-a
    ```

    名称只能包含字母、数字、`-`、`_` 和 `.`，长度为 1 到 63 个字符。没有设置 `worker-name` 的 Worker 使用 `host:port` 形式的地址作为名称，例如 `10.0.0.8:5802`。名称会和 Worker 的 `tag` 一起发送给 Master。

    如果名称取自 JVM 系统属性，所有 Worker 可以共用同一份 `seatunnel.yaml`，例如配置 `worker-name: ${seatunnel.worker.name}`，并在启动时添加 `-Dseatunnel.worker.name=worker-a`。如果节点读取了这一行但没有设置该属性，节点会启动失败，所以使用这份文件的每个节点都要设置该属性。

2. 在 Master 的 `seatunnel.yaml` 中开启 Worker 分组

    ```yaml
    seatunnel:
      engine:
        worker-group:
          enabled: true
    ```

    | 配置项                 | 默认值  | 说明                                                               |
    |------------------------|---------|--------------------------------------------------------------------|
    | `worker-group.enabled` | `false` | 是否在调度时使用 Worker 分组。                                     |
    | `worker-name`          | 无      | 当前 Worker 的固定名称。在 Worker 上配置，而不是在 Master 上配置。 |

    所有可能成为 Master 的节点都要打开这个开关：混合集群模式下是所有节点，分离集群模式下是 Master 节点。分组本身不在配置文件中定义。如果集群已经在运行，请参考[在运行中的集群上开启 Worker 分组](#在运行中的集群上开启-worker-分组)。

3. 通过 REST API 定义分组

    还没有定义过分组的集群只有内置的 `default` 分组。每个请求只修改一个分组或一个 Worker，请求中没有提到的分组保持不变。

    ```shell
    # 创建分组 A 和分组 B，并写入它们的 Worker
    curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a", "worker-b"]'
    curl -X POST http://localhost:8080/worker-groups/B -H 'Content-Type: application/json' -d '["worker-b", "worker-c"]'

    # 让 worker-c 专属于分组 B：把它从内置的 default 分组中移除
    curl -X DELETE http://localhost:8080/worker-groups/default/workers/worker-c
    ```

    之后的修改方式相同：

    ```shell
    # 向分组 A 添加一个 Worker，再把它移除
    curl -X POST http://localhost:8080/worker-groups/A/workers/worker-d
    curl -X DELETE http://localhost:8080/worker-groups/A/workers/worker-d

    # 替换分组 A 的全部成员，或者删除该分组
    curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a"]'
    curl -X DELETE http://localhost:8080/worker-groups/A
    ```

    - 一个 Worker 可以属于多个分组。分组名称的规则与 Worker 名称相同。
    - `default` 是内置分组。可以把 Worker 从中移除，也可以再放回去，但不能创建、替换或删除这个分组本身。
    - 可以添加尚未注册的 Worker。使用该名称的 Worker 注册后就会被使用。
    - 每个请求都会返回修改后的 Worker 分组。获取具体的使用信息，请参考 [REST API V2](rest-api-v2.md)。

4. 在作业配置中指定分组

    ```hocon
    env {
      parallelism = 1
      job.mode = "BATCH"
      worker_group = "A"
    }
    ```

### Worker 的选择方式

- 没有设置 `worker_group` 的作业使用内置的 `default` 分组。
- 所有已注册的 Worker 都属于 `default`，直到它被从中移除。把 Worker 加入其他分组不会让它离开 `default`。在上面的例子中，`worker-c` 专属于分组 `B`，而 `worker-b` 同时被 `A`、`B` 和 `default` 使用。
- 只有同时满足以下条件的 Worker 才是作业的候选节点：属于作业指定的分组、已在 Master 上注册、并且匹配作业的 `tag_filter`。`tag_filter` 的含义不变，可以和 `worker_group` 一起使用。
- 分组只用于缩小候选节点的范围。Slot 仍然由每个 Worker 自己统计和分配，所以被多个分组共享的 Worker 的容量不会被重复计算，分组也不会预留容量。
- 没有候选 Worker 或空闲 Slot 时，作业仍按 `job-schedule-strategy` 处理：`REJECT` 时失败，`WAIT` 时等待。
- 指定了未定义分组的作业会在提交时被拒绝。Worker 分组关闭时，指定了 `default` 以外分组的作业同样会被拒绝。
- Worker 名称必须唯一。如果两个已注册的 Worker 上报了相同的名称，只有先加入集群的那个会被调度，直到它离开集群。

### 在集群运行时修改分组

修改分组不需要重启。修改按以下方式生效：

- 分组成员关系在作业申请 Slot 时读取。修改之后的每一次 Slot 申请都会使用新的成员关系，包括之前已经提交、仍在等待的作业。
- 已经运行在某个 Worker 上的作业，在该 Worker 不再属于它的分组后会继续运行。作业之后申请的 Slot（例如 pipeline 重启后）来自当前的分组成员。如果要迁移这样的作业，请先用 savepoint 停止它，再重新启动。
- 已经拿到 Slot 但还没有部署任务的作业，会在部署前再检查一次。如果其间有 Worker 离开了分组，作业会归还 Slot，并向当前的分组成员重新申请。
- 修改按顺序逐个执行，所以两个管理员同时修改不同的分组或 Worker 时都会成功。如果希望修改以读取到的内容为前提，请加上 `?version=`，值为 `GET /worker-groups` 返回的 `version`：如果其间分组被修改过，这次修改会被拒绝。
- 返回 `200` 的修改在响应发出之前已经保存，之后接管的 Master 会从它开始。在另一个 Master 接管的过程中，修改可能返回 `409`：收到请求的节点已经不是当前 Master，或者新的 Master 在这次修改保存之前已经接管了分组。这样的修改不会替换新的 Master 正在使用的分组。请重新读取分组，如果修改没有生效，再重新发送。
- 需要两个请求才能完成的修改不是原子的，例如把一个 Worker 从一个分组移到另一个分组。在两个请求之间，该 Worker 会同时属于两个分组，或者不属于其中任何一个，这取决于请求的顺序。
- 正在运行或等待中的作业所使用的分组不能删除，正在提交的作业所指定的分组也不能删除，但可以修改它的成员。

### 分组定义保存在哪里

分组定义和作业状态一样保存在 Master 节点的集群状态中，所以它和使用这些分组的作业具有相同的持久性：

| 事件                                 | 之后的 Worker 分组                                                      |
|--------------------------------------|-------------------------------------------------------------------------|
| 集群第一次启动                       | 没有分组。在通过 REST API 定义分组之前，所有 Worker 都属于 `default`。   |
| 某个 Worker 重启                     | 不变。Worker 会以它的名称重新成为成员。                                 |
| 当前 Master 故障，由另一个 Master 接管 | 不变，但 `version` 会增大。和作业状态一样，这需要至少两个 Master 节点。 |
| 保存的分组定义无法读取               | 在恢复分组之前不调度任何作业，请参考[下文](#保存的分组定义无法读取时)。 |
| 所有节点停止，并且开启了 IMap 持久化 | 和作业状态一起从 IMap 持久化存储中恢复。                                |
| 所有节点停止，并且没有开启 IMap 持久化 | 和作业状态一起丢失。请在重新提交作业之前重新定义分组。                  |

IMap 持久化的配置请参考 [分离集群模式部署](separated-cluster-deployment.md) 或 [混合集群模式部署](hybrid-cluster-deployment.md)。在只有一个 Master 节点的集群中，重启该节点等同于停止所有节点。

在重新定义分组之前，所有 Worker 又都属于 `default`，所以没有指定分组的作业可能被调度到原本专属于某个分组的 Worker 上。

每当一个节点成为当前 Master 时，它都会把分组原样再保存一次，使用下一个 `version`。上一个 Master 此时还在保存的修改使用的是同一个版本号，所以它会被拒绝，而不会替换新的 Master 正在使用的分组。因此每次当前 Master 发生变化时，`version` 也会增大，带着此前读取的 `?version=` 的请求会返回 `409`。出于同样的原因，还没有定义过分组的集群的版本是 `1`。

在很短的时间内，一个节点可能还没有发现已经有另一个 Master 接管，发给这样的节点的修改仍然可能被保存。因此当前 Master 每 5 秒会把保存的分组与自己正在使用的分组比较一次，如果保存的分组更新，就改用保存的分组，这样作业不会长时间按照与保存内容不同的分组来分配。

### 保存的分组定义无法读取时

Master 在成为当前 Master 时读取分组定义，之后发现保存了更新的版本时会再次读取。如果保存的最新版本不是一份有效的定义，Master 不会自行退回到更早的版本，也不会当作没有分组。更早的版本可能还包含后来被移除的 Worker，而没有分组时所有 Worker 都会对所有作业开放。因此 Master 会停止调度作业，直到管理员检查过分组：

- 任何分组都不会分配 Slot，包括 `default`。等待 Slot 的作业与分组内没有已注册 Worker 的作业处理方式相同：`job-schedule-strategy` 为 `REJECT` 时失败，为 `WAIT` 时等待。
- 新提交的作业会被拒绝，错误信息中会说明原因。分组恢复之后（`RECOVERING`），`job-schedule-strategy` 为 `WAIT` 的集群会接受作业：作业等待，并在恢复调度之后启动。
- 分组不能修改。
- 正在运行的作业保留已有的 Slot 并继续运行，另一个 Master 接管时也是如此。需要重启的 pipeline 要申请新的 Slot，在恢复调度之前申请不到。
- 已保存的内容不会被删除或覆盖。

`GET /worker-groups` 的 `state` 会显示这一状态，Master 在读取定义时也会记录一条错误日志。

| `state`      | 含义                                                                | 是否调度作业 | 是否可以修改分组 |
|--------------|---------------------------------------------------------------------|--------------|------------------|
| `READY`      | 定义已读取。这是正常状态。                                          | 是           | 是               |
| `UNREADABLE` | 保存的最新版本无法读取。`unreadableDocument` 返回它保存时的原文。   | 否           | 否               |
| `RECOVERING` | 恢复操作已经放回了一个较早的版本，正在等待检查。                    | 否           | 是               |

按以下步骤让分组恢复使用：

1. 恢复分组

    ```shell
    curl -X POST http://localhost:8080/recover-worker-groups
    ```

    保存的版本中能够读取的最新一个会以新的版本号重新成为分组定义。如果保存的版本都无法读取，定义从没有分组开始。之后 `state` 为 `RECOVERING`，仍然不调度作业。

2. 检查分组

    恢复出来的定义比丢失的那份旧，所以至少缺少最后一次修改。请把响应中的分组与 `unreadableDocument` 以及预期的内容进行比较，并用 `/worker-groups` 上的常规请求补上缺少的修改。

3. 恢复调度

    ```shell
    curl -X POST http://localhost:8080/resume-worker-groups
    ```

    作业重新按当前的分组调度，无法读取的那份文档也会被删除。等待中的作业会启动，之前被拒绝的作业需要重新提交。

第 1 步之后调度不会自动恢复，因为在有人检查之前，恢复出来的版本可能让作业使用丢失的那次修改已经移除的 Worker。这个状态和分组定义保存在一起，所以在第 1 步和第 3 步之间接管的 Master 会继续暂停调度。

### 查看 Worker 分组

`GET /worker-groups` 返回 Worker 分组的版本、当前是否按分组调度作业（`state`）、所有分组、分组成员以及每个成员是否已注册。`GET /resource/workers` 会显示每个 Worker 的名称和所属分组，`GET /pending-jobs` 会显示等待中作业的分组以及它没有候选 Worker 的原因。获取具体的使用信息，请参考 [REST API V2](rest-api-v2.md)。

### 兼容性

- 不支持 Worker 分组的服务端会忽略 `worker_group`。因此 SeaTunnel 客户端在提交指定了分组的作业之前会先询问集群，如果集群不支持 Worker 分组就拒绝提交。通过这类服务端的 REST API 提交的作业不受此检查保护。
- Worker 名称与 Worker 的 tag 保存在一起，使用的键是 `seatunnel.worker.name`。在设置了 `worker-name` 或 `worker-group.enabled: true` 的节点上，更新运行中节点的 tags 时名称会被保留，并且不能通过该接口设置或修改这个键。在其他节点上，这个键和以前一样是普通的 tag。在使用 Worker 分组的集群上，请不要把这个键当作 tag 使用：Master 会把它的值当作 Worker 的名称。

### 在运行中的集群上开启 Worker 分组

开关在节点启动时读取，不支持 Worker 分组的版本会同时忽略这个开关和 `worker_group`。因此分组是否生效取决于哪个节点是当前 Master。请按以下顺序开启，这样在作业依赖分组之后，不会有忽略分组的节点成为当前 Master：

1. 升级所有节点，并保持 `worker-group.enabled` 关闭。可以在这一步同时为 Worker 设置 `worker-name`。
2. 在所有可能成为 Master 的节点上设置 `worker-group.enabled: true`，并逐个重启这些节点。
3. 这些节点全部重启之后，通过 REST API 定义分组。
4. 之后再提交设置了 `worker_group` 的作业。

在第 2 步期间，还没有打开开关的节点可能成为当前 Master。它会把所有作业调度到所有已注册的 Worker 上，并拒绝指定了 `default` 以外分组的作业。只要还没有定义分组，也没有作业指定分组，这就不会造成任何变化，所以要到第 3 步才定义分组。
