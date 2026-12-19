---
sidebar_position: 2
title: Cluster Architecture
---

# Kubernetes cluster architecture

The following default layout uses one master. See [Opt-in application HA](#opt-in-application-ha) for the multi-master layout.

Each submission creates resources with a unique application ID in the target namespace. The Job Pod runs the master. Worker Pods do not mount Kubernetes API tokens and communicate with the master through Hazelcast TCP.

```mermaid
flowchart TB
  client["SeaTunnel Application CLI"]
  api["Kubernetes API Server"]
  image["SeaTunnel application image"]
  checkpoint[("PVC / HDFS / Object storage")]

  subgraph ns["Application Namespace"]
    job["batch/v1 Job"]
    appConfig["Created Secret / ConfigMap<br/>optional runtime files"]
    runtimeConfig["ConfigMap<br/>SeaTunnel runtime configuration"]
    service["Headless Service<br/>master Pod selector"]
    master["Master Pod<br/>Zeta Master"]
    worker1["Worker Pod 1"]
    workerN["Worker Pod N"]
  end

  client -->|create / status / cancel| api
  api --> job
  job --> master
  appConfig -. mount .-> master
  appConfig -. mount .-> worker1
  appConfig -. mount .-> workerN
  runtimeConfig -. read-only mount .-> master
  runtimeConfig -. read-only mount .-> worker1
  runtimeConfig -. read-only mount .-> workerN
  master -. pod IP .-> worker1
  master -. pod IP .-> workerN
  master -->|create fixed workers| api
  api --> worker1
  api --> workerN
  image -. same immutable runtime .-> master
  image -. same immutable runtime .-> worker1
  image -. same immutable runtime .-> workerN
  worker1 -->|Hazelcast TCP| master
  workerN -->|Hazelcast TCP| master
  master --> checkpoint

  classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
  classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
  classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;
  class client,api layerCyan;
  class ns,job,master,worker1,workerN layerBlue;
  class appConfig,runtimeConfig,service,image,checkpoint layerPurple;
  linkStyle default stroke:#5db8e2,stroke-width:2px;
```

## Resource creation order

1. The submitter validates the user-owned runtime ConfigMap, then creates a suspended Job with `backoffLimit: 0`.
2. After receiving the Job UID, it creates the headless Service and, when `kubernetes.secret.*` or
   `kubernetes.configmap.<entry>.data` is configured, the owner-referenced application Secret and
   ConfigMap.
3. After the API confirms the dependent resources, it unsuspends the Job and returns the Job name without waiting for the master Pod. A TCP startup probe gives the Zeta master its configured startup window; readiness and liveness probes then check the Hazelcast master port. Use `status` or Pod events to observe slow image pulls, admission or scheduling problems.
4. The master starts an isolated Zeta cluster and creates a fixed number of worker Pods through the Kubernetes API. The master watches the application-labelled Pods through the Kubernetes watch API, so a deleted worker or a worker in a terminal phase is reported immediately; worker Pods carry no liveness probe.
5. Workers join the master over TCP at its Pod IP and register slots; the headless Service only selects the master Pod. Pod phase is used for failure detection; Zeta registration remains the source of worker readiness and slot capacity.
6. The master submits one Zeta job after every worker is ready.
7. After the job terminates, the master removes workers and exits. The Job records `Complete` or `Failed`.

## RBAC boundary

The submitter identity creates Jobs, Services, and the Secret/ConfigMap entries it declares, and
performs status and cancellation operations. The application ServiceAccount only needs to read its
Job and manage worker Pods. Only the master mounts the ServiceAccount token; workers do not access
the Kubernetes API.

## Network and capacity

Hazelcast TCP must be allowed between master and workers. A NetworkPolicy must permit application Pods to reach the master port and required member traffic.

The master does not provide task slots. Fixed capacity is:

```text
application.worker-count × application.worker.slots
```

Pod requests equal limits. Namespace quota, LimitRange, admission policies, and node capacity can prevent scheduling.

The Kubernetes API acknowledges Job, Secret, ConfigMap, and Service creation synchronously before the
Job is started. Runtime watches are therefore used for externally changing Pod lifecycle state. A
failed or ambiguous submission request compensates exactly the resources created by that submission,
so pre-existing resources with the same name are never deleted.

## Ownership and durable data

The created Secret/ConfigMap and the Service are owned by the Job and are garbage-collected when it
is deleted. Workers are explicitly cleaned by the application and carry application labels for
fallback deletion. Referenced ConfigMaps are user-owned, shared by the master and workers, and
retained after application cleanup.

A caller-owned checkpoint PVC has no Job owner reference, so success, failure, cancellation, or TTL expiry does not delete it. Remote checkpoint storage is also independent of the application lifecycle.

## Opt-in application HA

```hocon
kubernetes {
  ha.enabled = true
  master.replicas = 2
  ha.backup-count = 1
}
```

HA deploys two ordinary native Zeta masters and a fixed pool of worker Pods. A stable
ClusterIP provides client access; the headless discovery Service gives each master a distinct
peer address. Members advertise their own Pod addresses. Both masters must join the same cluster,
and all workers must join, before initial submission. See [Configuration](configuration.md) for the scheduling
and backup settings applied in HA mode.

### Deployment and native runtime

The suspended owner Job is created first. Its acknowledged UID owns the master StatefulSet,
Services, fixed worker Pods and generated configuration. After dependencies are created, the owner
is started as the sole native client. It prepares the graph and submits the immutable application
job ID through the existing Zeta client API. Masters use the existing standalone resource manager
for worker registration; they neither submit the application nor own Kubernetes worker cleanup.
Native Zeta handles election, scheduling and checkpoint recovery unchanged.

The owner is a submission client, not a metadata-only observer. It receives the resolved job
specification, required environment/Secret/ConfigMap mounts and plugin libraries. It uses the
configured master resources with a minimum 512Mi memory limit and the normal JVM heap ratio.
The native masters receive their peer, port, slot, and backup settings without the inline job specification.
Masters and workers do not mount Kubernetes API tokens. Only the owner needs in-cluster API access.

### Submission, failover and cleanup

- Initial submission waits for two native masters and the fixed worker count. Master replacement
  does not resubmit the graph or replace workers. Native master takeover retains the same job ID.
- Submission intent is recorded once using the owner UID and resource version. If the Kubernetes
  claim acknowledgement is lost, the owner can confirm its own claim before submitting. If the
  native submit acknowledgement is lost, the owner observes the existing job ID without resubmitting. Native
  `UNKNOWABLE`, a transport error or missing history is not a terminal success. If native recovery
  cannot recover the job, the owner and remaining workers can keep running indefinitely. Run
  application `cancel` to release them; an unknown status never permits automatic resubmission.
- Native `FINISHED`/`SAVEPOINT_DONE`, `FAILED` and `CANCELED` results are persisted before cleanup.
  Cleanup retries API deletion failures and removes only generated resources owned by the observed
  owner UID, with individual resource UID preconditions. User PVCs and referenced configuration
  remain. Created mounted configuration remains until owner Job TTL.
- Workers are fixed `Never`-restart Pods. After submission, a Pod that is Unknown or terminating
  does not by itself cause a terminal result. The owner keeps observing the same native job.
  A terminated or missing fixed worker can fail the deployment. The provider does not create a
  replacement. An operator must check the application status, cancel any remaining resources
  if necessary and decide whether to start a new application from a retained checkpoint.
- HA cleanup uses each worker Pod's configured termination grace period and waits for the owned
  compute objects to disappear from the Kubernetes API. API deletion cannot fence a writer on a
  partitioned node. After an unreachable node or an external force deletion, confirm the old writer
  has stopped or fence it at the sink before submitting another application against the same target.
- The owner retries transient Kubernetes API failures while observing a job. It stops if the owner
  Job is deleted or replaced and never reissues a native submission after an ambiguous acknowledgement.
- After observing an HA owner, application `cancel` deletes that Job by UID with foreground propagation. Its acknowledgement
  is distinct from observing that all dependent resources have disappeared.

The owner Job has no automatic retry, to avoid repeating ambiguous submissions. Owner process loss
is not covered by master HA: Kubernetes marks the Job failed, and its configured TTL collects owned
resources; explicit application cancellation can remove them sooner. This is not an Operator.

### Storage and guarantee limits

Every master must have access to the same retained checkpoints. Native storage semantics, retry
budgets and sink correctness are unchanged. Two masters do not provide quorum or fence partitioned
writers. Strict network-partition protection, simultaneous loss of both masters, worker replacement,
autoscaling, YARN HA and connector fencing are outside this feature.

### Native recovery dependency

Application HA uses the unchanged native Zeta engine and inherits its recovery limitations; no
separate experimental engine branch is required to build or run it. The Pod-loss and restore
checks do not establish safety for every terminal-callback replay, checkpoint-counter or storage
read race, stale-attempt report, or takeover-initialization interleaving.

Related engine work is tracked separately in [#12558](https://github.com/apache/seatunnel/issues/12558)
and [#12117](https://github.com/apache/seatunnel/issues/12117). These cover parts of checkpoint-state
coordination and coordinator lifecycle separation, not all the recovery cases above. An engine
correctness defect reproduced on this feature's supported path must be resolved independently
before that path can be considered safe; the deployment-only scope does not waive that requirement.

### HA permissions

Use separate namespace-scoped identities for the submitter and the owner. The HA owner Pod is the
only HA Pod configured to mount a Kubernetes API token automatically. No cluster-scoped permissions are needed.
The following manifests are also used by the HA integration tests:

- [Submitter Role](./ha-submitter-role.yaml): Job `create/get/patch/delete`, Pod
  `create/list/delete/deletecollection`, StatefulSet `create`, Service `create/get`, and generated
  Secret/ConfigMap `create`. The Pod deletion permissions retain cancellation cleanup when the
  owner is absent. Partial HA deployment rollback retries deletion by owner Job UID. After an
  ambiguous create response, the submitter first checks the suspended Job's identity and specification.
  If rollback cannot be confirmed, the deployment error names the Job for authorized manual cleanup.
  Kubernetes garbage collection removes its dependents, so child `get/delete` permissions are not
  required for that rollback. Secret/ConfigMap `get` is optional for validating referenced objects; add it
  with `resourceNames` limited to the references to validate. Without it, validation warns and
  leaves mount validation to Kubernetes.
- [Owner Role](./ha-owner-role.yaml): Job `get/patch`, Pod `list/delete`, StatefulSet `get/delete`,
  and Service `list/delete`. The owner does not create workers or read Secrets/ConfigMaps through
  the API; required files are mounted into its Pod.

Both single-master and HA application `cancel` first read the owner Job, so the caller needs Job
`get` as well as `delete`. A forbidden read fails cancellation instead of falling back to an
unscoped delete. HA `retrieve` also needs Service `get` to discover the ClusterIP endpoint.

An administrator applies and binds these Roles before submission, replacing `seatunnel-apps`,
`SUBMITTER` and the owner ServiceAccount name for the target deployment:

```bash
kubectl -n seatunnel-apps apply -f ha-submitter-role.yaml -f ha-owner-role.yaml
kubectl -n seatunnel-apps create rolebinding seatunnel-application-ha-submitter \
  --role=seatunnel-application-ha-submitter --user=SUBMITTER
kubectl -n seatunnel-apps create serviceaccount seatunnel-application-ha-owner
kubectl -n seatunnel-apps create rolebinding seatunnel-application-ha-owner \
  --role=seatunnel-application-ha-owner --serviceaccount=seatunnel-apps:seatunnel-application-ha-owner
```

Set `kubernetes.service-account = seatunnel-application-ha-owner` to use that owner identity. These Roles do not grant
permission to manage RBAC or provision user PVCs; administrators retain those responsibilities.

### Acceptance checks

Run `KubernetesApplicationHaIT` against the provider-only branch. Check active and standby master
loss, same native job and worker UID, renewed checkpoint progress, exact LocalFile output, native
cancellation, success/failure cleanup, API deletion retries and preservation of user resources.
After failover, cancellation with a stale owner UID must return HTTP 409. Verify that the original
Job has no deletion timestamp and checkpoints continue before cancelling with the current identity.
This check covers Kubernetes ownership only. It cannot establish physical-host HA or prevent
writes from a partitioned node.
