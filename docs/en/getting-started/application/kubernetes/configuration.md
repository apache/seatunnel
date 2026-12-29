---
sidebar_position: 5
title: Configuration
---

# Kubernetes configuration

Application Mode reads the `application.*` and `kubernetes.*` deployment settings on the submitting host.
Supply one job file per `-c`. For examples, see [Quick start](quick-start.md) and [Checkpoint recovery](checkpoint-recovery.md).

## Configuration sources

| Source | Configures | Notes |
| --- | --- | --- |
| Deployment file (`-a`) | `application.*` and `kubernetes.*` | Resolved on the submitting host. Put sensitive values here, not on the command line. |
| Option overrides (`-Dkey=value`) | Any deployment option | Resolved on the submitter too; command-line arguments may be visible to other users. |
| Job files (`-c`) | One job per file | The master receives each document verbatim and resolves `${VAR}` at runtime. |
| Pod environment | `${VAR}` values in the job | Built from `kubernetes.env`, `kubernetes.env-from.*` and mounted Secret/ConfigMap files on the master. |

:::caution
Command-line overrides (`-Dkey=value`) may be visible to other users on the submitting host. Keep
`kubernetes.kubeconfig` and other sensitive values in a permission-restricted deployment file.
:::

## Option reference

### Kubernetes options

| Name | Type | Required | Default value | Description |
| --- | --- | --- | --- | --- |
| `kubernetes.namespace` | string | no | `default` | Existing namespace containing all application resources. |
| `kubernetes.image` | string | yes | - | Image containing SeaTunnel, the provider, and job plugins. |
| `kubernetes.image-pull-policy` | enum | no | `IfNotPresent` | `Always`, `IfNotPresent`, or `Never`. |
| `kubernetes.image-pull-secrets` | list | no | - | Comma-separated existing Secret names used to pull images from private registries. |
| `kubernetes.service-account` | string | no | `default` | Existing ServiceAccount used by the master. |
| `kubernetes.seatunnel-home` | string | no | `/opt/seatunnel` | Absolute distribution path in the image, without `:`. |
| `kubernetes.configmap.<entry>` | map | no | - | ConfigMap mount entry: `ref` references an existing ConfigMap and mounts declared keys through `subPath`, while `data` entries are written into a ConfigMap SeaTunnel creates and owns. An optional `name` overrides the default `<application-id>-<entry>` so other options can reference it. |
| `kubernetes.secret-ref` | string | no | - | Existing Secret mounted read-only. The application leaves the Secret in place during cleanup. |
| `kubernetes.secret.name` | string | no | Application Job name | Name of the Secret SeaTunnel creates from `kubernetes.secret.data.*` entries. |
| `kubernetes.secret.data.<KEY>` | map | no | - | Key/value entry of the application Secret SeaTunnel creates; the Secret is owned by the Job and removed on cancellation. |
| `kubernetes.secret-directory` | string | no | `/etc/seatunnel-secrets/application` | Absolute directory for the read-only application Secret mount. |
| `kubernetes.env.<NAME>` | map | no | - | One environment variable per name: a literal value, `secret:<name>/<key>` or `configmap:<name>/<key>`. |
| `kubernetes.env-from.secret` | string | no | - | Existing Secret whose keys are all injected as environment variables (Kubernetes `envFrom.secretRef`). |
| `kubernetes.env-from.configmap` | string | no | - | Existing ConfigMap whose keys are all injected as environment variables (Kubernetes `envFrom.configMapRef`). |
| `kubernetes.kubeconfig` | string | no | SDK default | Local submitter kubeconfig; it is not sent to the master. Configure it in a permission-restricted deployment file rather than with `-D`. |
| `kubernetes.finished-job-retention-seconds` | int | no | `86400` | Positive retention period for completed or failed Jobs. |
| `kubernetes.active-deadline-seconds` | long | no | - | Absolute deadline in seconds counted from Job creation for the whole application, including master startup. Set it for unattended batch runs; unset keeps the Job active until the job finishes or is canceled. |
| `kubernetes.checkpoint-pvc` | string | no | - | Existing PVC mounted at `kubernetes.checkpoint-directory` in the master. |
| `kubernetes.checkpoint-directory` | string | no | `/opt/seatunnel/checkpoints` | Absolute container path where the checkpoint PVC is mounted on the master. |
| `kubernetes.master.hazelcast-config` | string | no | - | Hazelcast member configuration for the master: a file name under `<seatunnel-home>/config` or an absolute `.yaml`/`.yml`/`.xml` path. Not set keeps the built-in configuration. |
| `kubernetes.worker.hazelcast-config` | string | no | - | Hazelcast member configuration for worker containers, using the same forms as the master option. |
| `kubernetes.master.jvm-options-file` | string | no | `jvm_master_options` | Master JVM options file: a file name under `<seatunnel-home>/config` or an absolute path, applied through the Java `@argfile` syntax; `disabled` passes no argument file for the master. |
| `kubernetes.worker.jvm-options-file` | string | no | `jvm_worker_options` | Worker JVM options file, using the same forms as the master option. |
| `kubernetes.jvm-options-file` | string | no | `jvm_options` | Common JVM options file applied to master and workers before the role-specific file; `disabled` passes no common argument file. |
| `kubernetes.log4j-config-file` | string | no | `log4j2_client.properties` | Log4j2 configuration passed as `-Dlog4j2.configurationFile`: a file name under `<seatunnel-home>/config` or an absolute path. The default keeps console logs; set `log4j2.properties` for the file-based server configuration. |
| `kubernetes.seatunnel-config-file` | string | no | `config/seatunnel.yaml` | Engine configuration passed as `-Dseatunnel.config`: a path relative to `<seatunnel-home>` or an absolute `.yaml`/`.yml` path. |
| `kubernetes.master.labels` | map | no | - | Additional master Pod labels as comma-separated `key:value` pairs. SeaTunnel ownership labels are reserved. |
| `kubernetes.worker.labels` | map | no | - | Additional worker Pod labels as comma-separated `key:value` pairs. SeaTunnel ownership labels are reserved. |
| `kubernetes.master.annotations` | map | no | - | Master Pod annotations as comma-separated `key:value` pairs. |
| `kubernetes.worker.annotations` | map | no | - | Worker Pod annotations as comma-separated `key:value` pairs. |
| `kubernetes.master.node-selector` | map | no | - | Master Pod node selector as comma-separated `key:value` pairs. |
| `kubernetes.worker.node-selector` | map | no | - | Worker Pod node selector as comma-separated `key:value` pairs. |
| `kubernetes.master.tolerations` | list | no | - | Master Pod tolerations as `key[=value][:Effect]` entries separated by `;`, for example `dedicated=seatunnel:NoSchedule`. |
| `kubernetes.worker.tolerations` | list | no | - | Worker Pod tolerations, using the same syntax as the master option. |

### Application options

| Name | Type | Required | Default value | Description |
| --- | --- | --- | --- | --- |
| `application.name` | string | no | `seatunnel` | Readable prefix of the unique Job name. |
| `application.worker-count` | int | no | `1` | Fixed number of worker Pods. |
| `application.worker.memory-mb` | int | no | `1024` | Worker memory request and limit in MiB. |
| `application.worker.cpu-cores` | int | no | `1` | Worker CPU request and limit. |
| `application.worker.slots` | int | no | `2` | Fixed execution slots per worker. |
| `application.master.memory-mb` | int | no | `1024` | Master memory request and limit in MiB. |
| `application.master.cpu-cores` | int | no | `1` | Master CPU request and limit. |
| `application.master.port` | int | no | `5801` | Master Hazelcast TCP port. |
| `application.startup-timeout-millis` | long | no | `120000` | Applied to worker creation and registration on the master and to client connection setup; submission does not wait for master startup. |

:::note
Pod JVM heap uses 75% of the memory limit, leaving the remainder for off-heap allocations and JVM
overhead.
:::

:::note
`application.startup-timeout-millis` is not a job execution limit and does not bound submission.
The submitter returns as soon as the API accepts the started Job, so slow image pulls, admission,
or scheduling problems never fail the submit command; observe them with `status` and Pod events.
The master uses the same timeout separately for workers.
:::

## Images and registry credentials

Use `kubernetes.image-pull-secrets` for existing private-registry Secrets.

:::note
The provider does not create those credentials or expose an arbitrary Pod template. Local files and
plugin JARs referenced by a job are not downloaded dynamically and must already be present in the
image.
:::

## Permissions

Two identities access the Kubernetes API.

The **master Pod** runs with `kubernetes.service-account` and needs:

| Resource | Verbs | Required when |
| --- | --- | --- |
| Pods | `create`, `list`, `watch`, `delete`, `deletecollection` | always; `create`/`delete`/`deletecollection` manage worker Pods, `watch` reports a lost worker |
| Jobs | `get` | always; reads the owner Job |

The **submitting identity** runs `bin/seatunnel-application.sh` and needs:

| Resource | Verbs | Required when |
| --- | --- | --- |
| Jobs | `create`, `get`, `patch`, `delete` | always; `patch` unsuspends the Job after creation |
| Pods | `list`, `deletecollection` | always; `list` resolves the application status, `deletecollection` removes the Pods on `cancel` |
| Services | `create`, `delete` | always; the headless Service that selects the master Pod |
| ConfigMaps | `get` | `kubernetes.configmap.<entry>.ref`; without it the validation is skipped with a warning |
| ConfigMaps | `create`, `delete` | only with a created entry (`kubernetes.configmap.<entry>.data`) |
| Secrets | `create`, `delete` | only with `kubernetes.secret` |
| Secrets | `get` | only with `kubernetes.secret-ref`; without it the validation is skipped with a warning |

The quick start grants only the verbs its demo job uses; add the ConfigMap `get` rule and the
Secret rules when the deployment needs references or Secrets, then replace the submitter
RoleBinding subject with your user, group or CI ServiceAccount.

## Scheduling

Use `kubernetes.master.node-selector` / `kubernetes.worker.node-selector` to target a node pool,
and the matching `kubernetes.*.tolerations` to tolerate its taints. Workers are created by the
master at runtime, so worker tolerations travel inside the localized specification:

```hocon
kubernetes {
  master.node-selector = "pool:seatunnel"
  worker.node-selector = "pool:seatunnel"
  master.tolerations = "dedicated=seatunnel:NoSchedule"
  worker.tolerations = "dedicated=seatunnel:NoSchedule;spot:NoExecute"
}
```

Entries are `key[=value][:Effect]` separated by `;`: a key without a value uses the `Exists`
operator, and an explicit effect must be `NoSchedule`, `PreferNoSchedule` or `NoExecute`. Without
tolerations, the Pods stay `Pending` on a tainted node pool and report `had untolerated taint`
events.

## Job configuration

Supply each job as a separate file with `-c`. Each file can have its own `--job-id` and `--restore-job-id`.
The deployment file and `-D` options configure the shared application. Use `--restore-application-id` on the command line to recover a previous application. See [CLI](../cli.md).

:::caution
The Base64-encoded specification, including all submitted job files and localized settings, must fit in a single 96 KiB environment variable. The master Pod template contains that value. Anyone who can read the Job or Pod can decode them. The original documents are also stored in the application IMap. Keep credentials in Secrets and reference them with `${VAR}` in the job files. The master resolves these placeholders at runtime.
:::

## Secrets

An application Secret has two mutually exclusive modes. Both mount the Secret read-only at
`kubernetes.secret-directory` (default `/etc/seatunnel-secrets/application`) in the master and
worker Pods.

| Mode | Configuration | Lifecycle |
| --- | --- | --- |
| Reference | `kubernetes.secret-ref` | Created and managed by your platform; SeaTunnel never creates or deletes it. |
| Create | `kubernetes.secret.name` / `kubernetes.secret.data.*` | Created and owned by SeaTunnel; carries the Job owner reference and is removed with the application. |

**Reference an existing Secret.** SeaTunnel only mounts it. Inject its keys as Pod environment
variables when the job configuration uses `${VAR}` placeholders:

```hocon
kubernetes {
  secret-ref = platform-job-secrets
  env.MYSQL_PASSWORD = "secret:platform-job-secrets/password"
}
```

**Let SeaTunnel create the Secret.** `data` entries are resolved on the submitting host and written
into an Opaque Secret, whose default name is the application ID and can be overridden with `name`.
Inject the created keys through `kubernetes.env`:

```hocon
kubernetes {
  secret {
    name = seatunnel-job-secrets
    data.MYSQL_PASSWORD = ${MYSQL_PASSWORD}   # resolved on the submitting host
    data.S3_SECRET_KEY = "s3-secret-key"
  }
  env {
    MYSQL_PASSWORD = "secret:seatunnel-job-secrets/MYSQL_PASSWORD"
    S3_SECRET_KEY = "secret:seatunnel-job-secrets/S3_SECRET_KEY"
  }
}
```

:::caution
Keep connector credentials out of ConfigMaps: they are not confidential. Use a Secret with
`kubernetes.env`/`${VAR}` when the job needs them.
:::

## ConfigMaps and runtime files

Every `kubernetes.configmap.<entry>` entry mounts one or more files through `subPath` in both the
master and worker Pods. Each mounted key must declare its full container path in `mount`, so
SeaTunnel never assumes a configuration directory.

| Mode | Configuration | Lifecycle |
| --- | --- | --- |
| Reference | `ref` + `mount` | Created and managed by your platform; SeaTunnel only mounts it and validates the referenced keys before submission. |
| Create | `name` (optional) + `data` + `mount` | Created and owned by SeaTunnel as `name` or `<application-id>-<entry>`; carries the Job owner reference and is removed with the application. |

**Mount files from existing ConfigMaps.** Use one entry per ConfigMap to mount files from different
ConfigMaps at different paths:

```hocon
kubernetes.configmap {
  engine-config {
    ref = platform-engine-config
    mount.seatunnel.yaml = /opt/seatunnel/config/seatunnel.yaml
  }
  logging-config {
    ref = platform-logging-config
    mount.log4j2_client.properties = /opt/seatunnel/config/log4j2_client.properties
  }
}
```

Use triple-quoted values in `data` for YAML, properties and plain text. This example supplies the engine, Hazelcast, logging and JVM configuration files.

```hocon
kubernetes {
  configmap.runtime {
    name = seatunnel-runtime
    data.seatunnel.yaml = """
      seatunnel:
        engine:
          classloader-cache-mode: true
          checkpoint:
            interval: 10000
            timeout: 60000
      """
    data.hazelcast-master.yaml = """
      hazelcast:
        cluster-name: seatunnel
        network:
          port:
            auto-increment: false
            port: 5801
      """
    data.hazelcast-worker.yaml = """
      hazelcast:
        cluster-name: seatunnel
        network:
          port:
            auto-increment: true
            port: 5802
      """
    data.log4j2_client.properties = """
      rootLogger.level = INFO
      rootLogger.appenderRef.console.ref = console
      appender.console.type = Console
      appender.console.name = console
      """
    data.jvm_options = """
      -XX:+UseG1GC
      -XX:MaxMetaspaceSize=2g
      """
    mount.seatunnel.yaml = /opt/seatunnel/config/seatunnel.yaml
    mount.hazelcast-master.yaml = /opt/seatunnel/config/hazelcast-master.yaml
    mount.hazelcast-worker.yaml = /opt/seatunnel/config/hazelcast-worker.yaml
    mount.log4j2_client.properties = /opt/seatunnel/config/log4j2_client.properties
    mount.jvm_options = /opt/seatunnel/config/jvm_options
  }
  master.hazelcast-config = hazelcast-master.yaml
  worker.hazelcast-config = hazelcast-worker.yaml
}
```

:::note
Referenced ConfigMaps are never modified or deleted; their mounted keys are validated before
submission. When the submitting identity cannot read a referenced ConfigMap, validation is skipped
with a warning and the Pod still mounts it through its own service account.
:::

:::note
Created ConfigMaps are named `name` or `<application-id>-<entry>`, carry the Job owner reference and
disappear with the application. Set `name` when another option must reference the ConfigMap.
:::

:::tip
Every key is mounted individually through `subPath`, so a ConfigMap never hides the other files the
image ships in the same directory. Referenced keys and created keys may not share a mount path.
:::

Select mounted files with `kubernetes.seatunnel-config-file`, `kubernetes.master.hazelcast-config`, `kubernetes.worker.hazelcast-config`, `kubernetes.jvm-options-file`, the role-specific JVM settings and `kubernetes.log4j-config-file`.

## Environment variables

`kubernetes.env.<NAME>` injects one variable per name; the value is a literal, a Secret key
reference `secret:<name>/<key>` or a ConfigMap key reference `configmap:<name>/<key>`.
`kubernetes.env-from.secret` / `kubernetes.env-from.configmap` inject every key of an existing
object at once:

```hocon
kubernetes {
  env {
    JOB_MODE = "BATCH"                                               # literal value
    MYSQL_PASSWORD = "secret:platform-job-secrets/password"          # secretKeyRef
    ENGINE_FILE = "configmap:platform-engine-config/seatunnel.yaml"  # configMapKeyRef
  }
  env-from.secret = platform-extra-secrets
}
```

The master resolves `${VAR}` placeholders in each job using its Pod environment.

:::note
An explicit `env.<NAME>` wins over a duplicate key from `env-from`, and Kubernetes skips `envFrom`
keys that are not valid environment variable names.
:::

## JVM options and logging

Application mode passes the distribution JVM option files to the JVM through the Java `@argfile`
syntax: the common `jvm_options` first, then `jvm_master_options` in the master container and
`jvm_worker_options` in worker containers. Mount replacements through `kubernetes.configmap` and
they take effect without any other change:

```hocon
kubernetes.configmap.jvm-options {
  ref = platform-jvm-options
  mount.jvm_master_options = /opt/seatunnel/config/jvm_master_options
  mount.jvm_worker_options = /opt/seatunnel/config/jvm_worker_options
}
```

Set `kubernetes.master.jvm-options-file` or `kubernetes.worker.jvm-options-file` to an absolute
path for a different location, or to `disabled` to pass no argument file for that role.

:::note
The mandatory Java 11+ module flags (`--add-opens` / `--add-exports`) used by Hazelcast and the
Kerberos configuration reload are always appended, so a mounted file only adds or overrides
options.
:::

Logging uses `kubernetes.log4j-config-file` (default `log4j2_client.properties`, console appenders
so `kubectl logs` stays readable). Set it to `log4j2.properties` to use the distribution's
file-based server configuration, and mount that file at the configured path; logs then go to
`<seatunnel-home>/logs`.

## Complete example

```hocon
application {
  name = "example-batch"
  worker-count = 2
  master.memory-mb = 1024
  master.cpu-cores = 1
  worker.memory-mb = 2048
  worker.cpu-cores = 2
  worker.slots = 4
  startup-timeout-millis = 180000
}

kubernetes {
  namespace = seatunnel
  image = "registry.example.com/seatunnel/application:3.1.0"
  image-pull-policy = IfNotPresent
  service-account = seatunnel-application

  # Platform-managed runtime files
  configmap.runtime {
    ref = platform-runtime-config
    mount.seatunnel.yaml = /opt/seatunnel/config/seatunnel.yaml
    mount.log4j2_client.properties = /opt/seatunnel/config/log4j2_client.properties
    mount.hazelcast-master.yaml = /opt/seatunnel/config/hazelcast-master.yaml
    mount.hazelcast-worker.yaml = /opt/seatunnel/config/hazelcast-worker.yaml
    mount.jvm_options = /opt/seatunnel/config/jvm_options
  }

  # Credentials stay in a Secret; the job references them with ${VAR}.
  secret-ref = platform-job-secrets
  env {
    MYSQL_PASSWORD = "secret:platform-job-secrets/password"
  }

  master.hazelcast-config = hazelcast-master.yaml
  worker.hazelcast-config = hazelcast-worker.yaml
  checkpoint-pvc = seatunnel-checkpoints
  finished-job-retention-seconds = 86400
}
```

```bash
bin/seatunnel-application.sh submit --target kubernetes -a kubernetes.conf -c orders.conf -c customers.conf
```

## Capacity planning

:::caution
Pod requests equal limits. Plan worker count, worker slots, job parallelism, ResourceQuota,
LimitRange, and node capacity together. The master does not provide task slots.
:::
