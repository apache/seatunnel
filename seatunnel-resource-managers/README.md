# SeaTunnel resource managers

> Application mode is an experimental feature.

Optional Kubernetes provider for native Zeta application mode. Each application runs one dedicated master and a fixed number of workers.

```text
seatunnel-resource-managers/
├── pom.xml                       # Parent and aggregator; inherits the repository root
└── kubernetes/                   # Maven artifact: seatunnel-resource-manager-kubernetes
    ├── pom.xml
    └── src/                      # Entrypoint plus config/, cli/, exception/, kubeclient/ and worker/
```

There is no resource-manager `core` module. Shared `ApplicationSpecification`, `JobSpecification` and `WorkerSpecification` live in engine-common under `org.apache.seatunnel.engine.common.config.spec`; `ApplicationOptions` lives in `engine.common.config.server` and `SeatunnelApplicationConfig` in `engine.common.config`. These modules do not depend on platform SDKs.

Engine client owns native Zeta job communication and the deployment SPI. Engine server runs one `ApplicationJobManager` per application and creates an `ApplicationJobExecutionEnvironment` for each job. The manager prepares jobs concurrently, tracks the application outcome and releases the shared workers. Each environment builds its own DAG, submits it to the coordinator and tracks the native job result. Platform providers implement deployment and worker drivers. The master and worker CLIs prepare configuration and call `SeaTunnelServerStarter.createHazelcastInstance`. The master CLI shuts down the server after the manager returns.

```text
engine-common → seatunnel-api
engine-core → engine-common, seatunnel-core-starter
engine-server → engine-core
engine-client → engine-server
seatunnel-starter → engine-client, engine-server
kubernetes → engine-client, engine-server
seatunnel-dist → seatunnel-starter, kubernetes
```

The deployment-provider SPI resource is `META-INF/services/org.apache.seatunnel.engine.client.deployment.ApplicationClusterDescriptorFactory`.

Arrows mean “depends on”. The root reactor has one `seatunnel-resource-managers` module entry. Its parent POM aggregates `kubernetes`. CI explicitly selects `ci` to exclude distribution packaging.

To build the standard SeaTunnel distribution with the Kubernetes provider:

```shell
./mvnw -Prelease,seatunnel -pl seatunnel-dist -am \
  -DskipTests -Dskip.ui=true package
```

The standard archive is `seatunnel-dist/target/apache-seatunnel-${version}-bin.tar.gz`. The provider bundle is placed in `resource-managers/kubernetes` inside the distribution, and the launcher loads only the selected platform.

The unified E2E module uses Maven dependencies to prepare its test runtime, following the existing connector E2E staging mechanism:

```shell
./mvnw -T 1 -B verify -DskipUT=true -DskipIT=false \
  -D"license.skipAddThirdParty"=true -D"skip.ui"=true --no-snapshot-updates \
  -pl :seatunnel-resource-managers-e2e -am -Pci
```

At `process-test-resources`, `maven-dependency-plugin:copy` stages the Kubernetes provider and its runtime artifacts under `target/test-classes/e2e-dependencies`. Tests resolve these files through the shared `DependencyJar` utility and prepare a temporary SeaTunnel directory with the repository configuration and scripts. Kubernetes builds its image from this directory. No prebuilt distribution or additional assembly descriptor is required. The suite reads FakeSource, Console and Assert jobs from `src/test/resources/kubernetes`; follow the Kubernetes guide for running the integration tests.

Persistent checkpoints use the existing Engine storage configuration, including HDFS and object stores. A new application can restore a previous job's checkpoint using its native job ID. This recovery path does not require Hazelcast backup replicas; automatic master failover is not provided.
