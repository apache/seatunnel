---
sidebar_position: 9
---

# Resource Isolation

SeaTunnel can add `tag` to each worker node, when you submit job you can use `tag_filter` to filter the node you want run this job.

## Configuration

1. update the config in `hazelcast.yaml`,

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
    
    In this config, we specify the tag by `member-attributes`, the node has `group=platform, team=team1` tags.

2. add `tag_filter` to your job config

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

    **Notice:**
   - If not set `tag_filter` in job config, it will random choose the node in all active nodes.
   - When you add multiple tag in `tag_filter`, it need all key exist and value match. if all node not match, you will get `NoEnoughResourceException` exception.

    ![img.png](../../../images/resource-isolation.png)

3. update running node tags by rest api (optional)

    for more information, please refer to [Update the tags of running node](rest-api-v2.md)


## Worker Groups

A tag is attached to each worker separately. A worker group is a named list of workers that the master owns: a job names one group and only runs on the workers in it, and the groups can be viewed and changed in one place while the cluster is running.

Worker groups are disabled by default. While they are disabled, jobs are scheduled exactly as described above.

### Configuration

1. Give each worker a stable name in its `seatunnel.yaml`

    ```yaml
    seatunnel:
      engine:
        worker-name: worker-a
    ```

    A name may only contain letters, digits, `-`, `_` and `.`, and must be 1 to 63 characters long. A worker without `worker-name` is identified by its address in the form `host:port`, for example `10.0.0.8:5802`. The name is sent to the master together with the worker tags.

    All workers can share one `seatunnel.yaml` when the name is taken from a JVM system property, for example `worker-name: ${seatunnel.worker.name}` together with `-Dseatunnel.worker.name=worker-a`. A node that reads this line without the property being set fails to start, so set the property on every node that uses the file.

2. Enable worker groups in `seatunnel.yaml` of the master

    ```yaml
    seatunnel:
      engine:
        worker-group:
          enabled: true
    ```

    | Option                 | Default | Description                                                                         |
    |------------------------|---------|-------------------------------------------------------------------------------------|
    | `worker-group.enabled` | `false` | Whether worker groups are used for scheduling.                                      |
    | `worker-name`          | none    | The stable name of this worker. It is configured on the worker, not on the master.  |

    Set the switch on every node that can become the master: every node in hybrid cluster mode, and the master nodes in separated cluster mode. The groups themselves are not configured in a file. For a cluster that is already running, see [Enable worker groups on a running cluster](#enable-worker-groups-on-a-running-cluster).

3. Define the groups through the REST API

    A cluster on which nothing has been defined has only the built-in `default` group. Each request changes one group or one worker, and the groups it does not name stay as they are.

    ```shell
    # Create group A and group B with their workers
    curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a", "worker-b"]'
    curl -X POST http://localhost:8080/worker-groups/B -H 'Content-Type: application/json' -d '["worker-b", "worker-c"]'

    # Keep worker-c for group B: remove it from the built-in default group
    curl -X DELETE http://localhost:8080/worker-groups/default/workers/worker-c
    ```

    Later changes are made in the same way:

    ```shell
    # Add one worker to group A, and remove it again
    curl -X POST http://localhost:8080/worker-groups/A/workers/worker-d
    curl -X DELETE http://localhost:8080/worker-groups/A/workers/worker-d

    # Replace all members of group A, or delete the group
    curl -X POST http://localhost:8080/worker-groups/A -H 'Content-Type: application/json' -d '["worker-a"]'
    curl -X DELETE http://localhost:8080/worker-groups/A
    ```

    - A worker can belong to several groups. A group name follows the same rule as a worker name.
    - `default` is the built-in group. A worker can be removed from it and put back, but the group itself cannot be created, replaced or deleted.
    - A worker that has not registered yet can be added. It is used as soon as a worker with that name registers.
    - Every request returns the worker groups after the change. For more information, please refer to [REST API V2](rest-api-v2.md).

4. Name the group in your job config

    ```hocon
    env {
      parallelism = 1
      job.mode = "BATCH"
      worker_group = "A"
    }
    ```

### How workers are chosen

- A job that does not set `worker_group` uses the built-in `default` group.
- Every registered worker is a member of `default` until it is removed from it. Adding a worker to another group does not remove it from `default`. In the example above `worker-c` is dedicated to group `B`, while `worker-b` is used by `A`, `B` and `default`.
- A worker is a candidate for a job only if it is a member of the job's group, is registered on the master, and matches the job's `tag_filter`. `tag_filter` keeps its meaning and can be combined with `worker_group`.
- A group only narrows the candidates. Slots are still counted and granted by each worker, so the capacity of a worker that is shared by several groups is never counted twice, and a group does not reserve capacity.
- When no candidate worker or free slot exists, the job follows `job-schedule-strategy` as before: it fails with `REJECT` and waits with `WAIT`.
- A job that names a group which is not defined is rejected when it is submitted. While worker groups are disabled, a job that names a group other than `default` is rejected as well.
- Worker names must be unique. If two registered workers report the same name, only the one that joined the cluster first is scheduled until it leaves.

### Change the groups while the cluster is running

A change needs no restart. It is applied as follows:

- Membership is read when a job requests slots. A change is used by every slot request that comes after it, including the requests of a job that was submitted earlier and is still waiting.
- A job that already runs on a worker keeps running there when the worker is no longer in its group. Slots that the job requests later, for example after a pipeline restart, come from the current members. To move such a job, stop it with a savepoint and start it again.
- A job that has received its slots but has not deployed its tasks yet is checked once more right before deployment. If a worker left the group in between, the job returns the slots and requests them again from the current members.
- Changes are applied one after another, so two administrators who change different groups or workers at the same time both succeed. To make a change depend on what you read, add `?version=` with the `version` returned by `GET /worker-groups`: the change is then rejected if the groups were changed in between.
- A change that is answered with `200` is stored before the response is sent, and a master that takes over later starts from it. While another master takes over, a change can be answered with `409` instead: the node that received it is not the active master any more, or the new master took the groups over before the change was stored. Such a change never replaces the groups the new master works with. Read the groups again and repeat the change if it is not there.
- A change that takes two requests, such as moving a worker from one group to another, is not atomic. Between the two requests the worker is in both groups or in neither, depending on the order you choose.
- A group that running or pending jobs use cannot be deleted, and neither can the group of a job that is being submitted. Its members can still be changed.

### Where the definition is kept

The definition is kept in the cluster state of the master nodes, next to the job state, so it is as durable as the jobs that name the groups:

| Event                                              | Worker groups afterwards                                                                 |
|----------------------------------------------------|------------------------------------------------------------------------------------------|
| A cluster starts for the first time                | None. Every worker is in `default` until the groups are defined through the REST API.     |
| A worker restarts                                  | Unchanged. The worker is a member again under its name.                                  |
| The active master fails and another one takes over | Unchanged, under a new `version`. This needs at least two master nodes, as for the job state. |
| The stored definition cannot be read               | No job is placed until the groups are recovered, see [below](#when-the-stored-definition-cannot-be-read). |
| All nodes are stopped, IMap persistence is enabled | Restored from the IMap persistence storage together with the job state.                  |
| All nodes are stopped, IMap persistence is off     | Lost together with the job state. Define the groups again before you resubmit the jobs.  |

For IMap persistence, please refer to [Separated Cluster Deployment](separated-cluster-deployment.md) or [Hybrid Cluster Deployment](hybrid-cluster-deployment.md). On a cluster with a single master node, a restart of that node is the same as stopping all nodes.

Until the groups are defined again, every worker is in `default` again, so a job that names no group can be placed on a worker that used to be dedicated to a group.

Each time a node becomes the active master, it stores the groups once more, unchanged, under the next `version`. A change that the previous master was still storing at that moment was made for the same version number, so it is rejected instead of replacing the groups the new master works with. The `version` therefore also goes up each time the active master changes, and a request that sends a `?version=` from before that change is answered with `409`. For the same reason a cluster on which no group has been defined yet is at version `1`.

For a short time a node may not have noticed yet that another master took over, and a change that reaches such a node can still be stored. The active master therefore compares the stored groups with its own every 5 seconds and continues with the stored ones if they are newer, so jobs are not placed for long with groups that differ from the stored ones.

### When the stored definition cannot be read

The master reads the definition when it becomes the active master, and again when it finds a newer stored version. If the newest stored version is not a valid definition, the master does not go back to an older version or to no groups on its own. An older version may still list a worker that the lost change removed, and without groups every worker would be open to every job. The master stops placing jobs instead, until an administrator has looked at the groups:

- No slot is granted in any group, including `default`. A job that waits for slots is handled like a job whose group has no registered worker: it fails with `job-schedule-strategy: REJECT` and waits with `WAIT`.
- A job that is submitted is rejected, and the error names the reason. Once the groups have been recovered (`RECOVERING`), a cluster with `job-schedule-strategy: WAIT` accepts the job instead: it waits and starts after placement is resumed.
- The groups cannot be changed.
- Jobs that are running keep their slots and keep running, also when another master takes over. A pipeline that has to restart needs new slots and does not get them until placement is resumed.
- Nothing that is stored is removed or overwritten.

`GET /worker-groups` shows this in `state`, and the master logs an error when it reads the definition.

| `state`      | Meaning                                                                                 | Jobs are placed | Groups can be changed |
|--------------|-----------------------------------------------------------------------------------------|-----------------|-----------------------|
| `READY`      | The definition was read. This is the normal state.                                      | Yes             | Yes                   |
| `UNREADABLE` | The newest stored version cannot be read. `unreadableDocument` returns it as stored.    | No              | No                    |
| `RECOVERING` | An older version was put back by the recovery and is being checked.                     | No              | Yes                   |

To bring the groups back into use:

1. Recover the groups

    ```shell
    curl -X POST http://localhost:8080/recover-worker-groups
    ```

    The newest stored version that can be read becomes the definition again, under a new version number. If no stored version can be read, the definition starts without groups. `state` is `RECOVERING` afterwards and jobs are still not placed.

2. Check the groups

    The recovered definition is older than the one that was lost, so it lacks at least the last change. Compare the groups in the response with `unreadableDocument` and with what you expect, and repeat the changes that are missing with the usual requests on `/worker-groups`.

3. Resume placement

    ```shell
    curl -X POST http://localhost:8080/resume-worker-groups
    ```

    Jobs are placed again, with the groups as they are now, and the document that could not be read is removed. Jobs that waited start, and jobs that were rejected have to be submitted again.

Placement does not start again by itself after step 1, because the recovered version could let jobs use a worker that the lost change had removed, before anybody has looked at it. The state is kept together with the definition, so a master that takes over between step 1 and step 3 keeps placement on hold.

### View the worker groups

`GET /worker-groups` returns the version of the worker groups, whether jobs are placed with them (`state`), the groups, their members and whether each member is registered. `GET /resource/workers` shows the name and the groups of each worker, and `GET /pending-jobs` shows the group of a waiting job and why it has no candidate worker. For more information, please refer to [REST API V2](rest-api-v2.md).

### Compatibility

- A server that does not support worker groups ignores `worker_group`. The SeaTunnel client therefore asks the cluster before it submits a job that names a group, and refuses to submit the job if the cluster does not support worker groups. A job submitted through the REST API of such a server is not protected by this check.
- The worker name is carried next to the worker tags, under the key `seatunnel.worker.name`. On a node that has a `worker-name` or has `worker-group.enabled: true`, updating the tags of the running node keeps the name, and the key cannot be set or changed through that API. On every other node the key is an ordinary tag, as before. Do not use it as a tag on a cluster that uses worker groups: the master reads its value as the name of the worker.

### Enable worker groups on a running cluster

The switch is read when a node starts, and a version that does not support worker groups ignores both the switch and `worker_group`. Whether the groups are used therefore depends on which node is the active master. Enable the feature in this order, so that no node that ignores the groups can become the active master once jobs rely on them:

1. Upgrade every node and leave `worker-group.enabled` off. The workers can get their `worker-name` in the same step.
2. Set `worker-group.enabled: true` on every node that can become the master, and restart these nodes one after another.
3. After all of them have been restarted, define the groups through the REST API.
4. After that, submit jobs that set `worker_group`.

During step 2 a node that does not have the switch yet can become the active master. It schedules every job on every registered worker and rejects a job that sets a group other than `default`. This changes nothing as long as no group is defined and no job names one, which is why the groups are only defined in step 3.
