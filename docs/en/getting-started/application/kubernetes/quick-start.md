---
sidebar_position: 3
title: Quick Start
---

# Kubernetes quick start

Application Mode runs one isolated Zeta cluster per submission. The submitter creates a suspended
Kubernetes Job plus its dependencies, starts it and returns immediately; the master Pod starts the
fixed workers, runs the submitted jobs, releases the workers and exits.

## 1. Prepare the image

The application image is the standard SeaTunnel distribution with the Kubernetes resource manager
in `resource-managers/kubernetes/`. Use a released image that includes Application Mode, or build
your own to pick up unreleased changes or extra connectors.

### Released image

```bash
docker pull apache/seatunnel:<version>
docker tag apache/seatunnel:<version> registry.example.com/seatunnel:application
```

### Custom image

Build the distribution from source:

```bash
./mvnw -Prelease,seatunnel -pl seatunnel-dist -am -DskipTests -Dskip.ui=true package
```

Build the image from the produced archive:

```dockerfile
FROM eclipse-temurin:11-jdk
ADD apache-seatunnel-<version>-bin.tar.gz /opt/
RUN mv /opt/apache-seatunnel-<version> /opt/seatunnel
ENV SEATUNNEL_HOME=/opt/seatunnel
WORKDIR /opt/seatunnel
```

Put `apache-seatunnel-<version>-bin.tar.gz` from `seatunnel-dist/target/` next to the Dockerfile
(the `ADD` path is relative to the build context) and build the image:

```bash
cp seatunnel-dist/target/apache-seatunnel-<version>-bin.tar.gz .
docker build -t registry.example.com/seatunnel:application .
```

Either way, `kubernetes.image` must name an image the cluster can pull: push it to a registry, or
load it into a local cluster (`minikube image load`, `kind load docker-image`).

:::note
The image must contain `starter/`, `config/`, `lib/`, `connectors/` and
`resource-managers/kubernetes/`, plus every connector, format and driver used by the job.
:::

## 2. Create namespace and RBAC

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: seatunnel-apps
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: seatunnel-application
  namespace: seatunnel-apps
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: seatunnel-application
  namespace: seatunnel-apps
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["create", "list", "watch", "delete", "deletecollection"]
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: seatunnel-application
  namespace: seatunnel-apps
subjects:
  - kind: ServiceAccount
    name: seatunnel-application
    namespace: seatunnel-apps
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: seatunnel-application
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: seatunnel-application-submitter
  namespace: seatunnel-apps
rules:
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["create", "get", "patch", "delete"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["list", "deletecollection"]
  - apiGroups: [""]
    resources: ["services"]
    verbs: ["create", "delete"]
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["create", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: seatunnel-application-submitter
  namespace: seatunnel-apps
subjects:
  - kind: ServiceAccount
    name: seatunnel-submitter
    namespace: seatunnel-apps
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: seatunnel-application-submitter
```

```bash
kubectl apply -f application-rbac.yaml
```

Replace the submitter subject with the identity that runs `bin/seatunnel-application.sh`.

## 3. Create the deployment configuration

Copy the deployment and job templates to separate files. Update the image, namespace and service account in `kubernetes.conf`.

```bash
cp config/v1.kubernetes.conf.template kubernetes.conf
cp config/v2.batch.config.template job.conf
```

```hocon
application {
  name = "example"
  worker-count = 2
}

kubernetes {
  namespace = "seatunnel-apps"
  image = "registry.example.com/seatunnel:application"
  service-account = "seatunnel-application"
}
```

Use an additional `-c` for each concurrent job. Ensure the worker pool has enough slots for all jobs.

## 4. Submit and inspect

```bash
bin/seatunnel-application.sh submit --target kubernetes -a kubernetes.conf -c job.conf
bin/seatunnel-application.sh status --target kubernetes --id APPLICATION_ID -a kubernetes.conf --wait
bin/seatunnel-application.sh cancel --target kubernetes --id APPLICATION_ID -a kubernetes.conf

kubectl -n seatunnel-apps get jobs,pods,services
kubectl -n seatunnel-apps describe job APPLICATION_ID
kubectl -n seatunnel-apps logs job/APPLICATION_ID
```

:::note
`submit` returns when Kubernetes accepts the started Job. Use `status --wait` or `submit --wait` to wait for the terminal result.
:::

See [Commands](commands.md) for every argument, the exit-code contract, and the `kubectl`
inspection patterns.
