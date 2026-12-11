---
sidebar_position: 7
---

# Checkpoint Storage

## Introduction

Checkpoint is a fault-tolerant recovery mechanism. This mechanism ensures that when the program is running, it can recover itself even if it suddenly encounters an exception.

### Checkpoint Storage

Checkpoint Storage is a storage mechanism for storing checkpoint data.

SeaTunnel Engine supports the following checkpoint storage types:

- HDFS (OSS,COS,S3,GCS,HDFS,LocalFile)
- LocalFile (native), (it's deprecated: use Hdfs(LocalFile) instead.

We use the microkernel design pattern to separate the checkpoint storage module from the engine. This allows users to implement their own checkpoint storage modules.

`checkpoint-storage-api` is the checkpoint storage module API, which defines the interface of the checkpoint storage module.

If you want to implement your own checkpoint storage module, you need to implement the `CheckpointStorage` and provide the corresponding `CheckpointStorageFactory` implementation.

### Checkpoint Storage Configuration

The configuration of the `seatunnel-server` module is in the `seatunnel.yaml` file.

```yaml

seatunnel:
    engine:
        checkpoint:
            storage:
                type: hdfs # plugin name of checkpoint storage, we support hdfs(S3, local, hdfs), localfile (native local file) is the default, but this plugin is deprecated
                # plugin configuration
                plugin-config: 
                  namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
                  K1: V1 # plugin other configuration
                  K2: V2 # plugin other configuration   
```

Notice: namespace must end with "/".

#### Credentials from environment variables

Object storage credentials can be supplied by the cloud SDK from environment variables. Set
the corresponding credential provider key and do not put static access keys or secret keys in
`seatunnel.yaml`:

| `storage.type` | Credential provider key | Provider class | Environment variables |
| --- | --- | --- | --- |
| `s3` | `fs.s3a.aws.credentials.provider` | `com.amazonaws.auth.EnvironmentVariableCredentialsProvider` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN` |
| `oss` | `fs.oss.credentials.provider` | `com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider` | `OSS_ACCESS_KEY_ID`, `OSS_ACCESS_KEY_SECRET`, optional `OSS_SESSION_TOKEN` |
| `cos` | `fs.cosn.credentials.provider` | `org.apache.hadoop.fs.cosn.auth.EnvironmentVariableCredentialsProvider` | `COSN_SECRET_ID`, `COSN_SECRET_KEY` |

The environment variables and provider implementations are fixed by the underlying Hadoop
filesystem and cloud SDK. Inject the variables into every SeaTunnel process that accesses
checkpoint storage. Existing static credential and cloud-native identity configurations remain
supported.

GCS uses Application Default Credentials instead of a credential provider key. Configure
`GOOGLE_APPLICATION_CREDENTIALS` with a mounted key file when needed, or rely on Workload Identity
and other ADC mechanisms.

#### OSS

Aliyun OSS based hdfs-file you can refer [Hadoop OSS Docs](https://hadoop.apache.org/docs/stable/hadoop-aliyun/tools/hadoop-aliyun/index.html) to config oss.

Except when interacting with oss buckets, the oss client needs the credentials needed to interact with buckets.
The client supports multiple authentication mechanisms and can be configured as to which mechanisms to use, and their order of use. Custom implementations of org.apache.hadoop.fs.aliyun.oss.AliyunCredentialsProvider may also be used.
If you used AliyunCredentialsProvider (can be obtained from the Aliyun Access Key Management), these consist of an access key, a secret key.
You can config like this:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: oss
          oss.bucket: oss://your-bucket
          fs.oss.accessKeyId: your-access-key
          fs.oss.accessKeySecret: your-secret-key
          fs.oss.endpoint: endpoint address
```

To use credentials from environment variables, remove `fs.oss.accessKeyId` and
`fs.oss.accessKeySecret` and select the environment variable provider. `OSS_ACCESS_KEY_ID` and
`OSS_ACCESS_KEY_SECRET` must be available to every master and worker:

```yaml
seatunnel:
  engine:
    checkpoint:
      storage:
        type: hdfs
        plugin-config:
          namespace: /seatunnel/checkpoint/
          storage.type: oss
          oss.bucket: oss://your-bucket
          fs.oss.endpoint: oss-cn-hangzhou.aliyuncs.com
          fs.oss.credentials.provider: com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider
```

For additional reading on the Hadoop Credential Provider API, you can see: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

For Aliyun OSS Credential Provider implements, you can see: [Auth Credential Providers](https://github.com/aliyun/aliyun-oss-java-sdk/tree/master/src/main/java/com/aliyun/oss/common/auth)

#### COS

Tencent COS based hdfs-file you can refer [Hadoop COS Docs](https://hadoop.apache.org/docs/stable/hadoop-cos/cloud-storage/) to config COS.

Except when interacting with cos buckets, the cos client needs the credentials needed to interact with buckets.
The client supports multiple authentication mechanisms and can be configured as to which mechanisms to use, and their order of use. Custom implementations of com.qcloud.cos.auth.COSCredentialsProvider may also be used.
If you used SimpleCredentialsProvider (can be obtained from the Tencent Cloud API Key Management), these consist of an access key, a secret key.
You can config like this:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: cos
          cos.bucket: cosn://your-bucket
          fs.cosn.credentials.provider: org.apache.hadoop.fs.cosn.auth.SimpleCredentialsProvider
          fs.cosn.userinfo.secretId: your-secretId
          fs.cosn.userinfo.secretKey: your-secretKey
          fs.cosn.bucket.region: your-region
```

To use credentials from environment variables, remove the static `secretId` and `secretKey`
entries and configure:

```yaml
          storage.type: cos
          cos.bucket: cosn://your-bucket
          fs.cosn.bucket.region: your-region
          fs.cosn.credentials.provider: org.apache.hadoop.fs.cosn.auth.EnvironmentVariableCredentialsProvider
```

`COSN_SECRET_ID` and `COSN_SECRET_KEY` must be available to every master and worker.

For additional reading on the Hadoop Credential Provider API, you can see: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

For additional COS configuration, you can see: [Tencent Hadoop-COS Docs](https://doc.fincloud.tencent.cn/tcloud/Storage/COS/846365/hadoop)

Please add the following jar to the lib directory:
- [hadoop-cos-3.4.1.jar](https://mvnrepository.com/artifact/org.apache.hadoop/hadoop-cos/3.4.1)
- [cos_api-bundle-5.6.69.jar](https://mvnrepository.com/artifact/com.qcloud/cos_api-bundle/5.6.69)
- [hadoop-shaded-guava-1.1.1.jar](https://mvnrepository.com/artifact/org.apache.hadoop.thirdparty/hadoop-shaded-guava/1.1.1)

#### GCS

Google Cloud Storage based hdfs-file uses the [Hadoop GCS connector](https://github.com/GoogleCloudDataproc/hadoop-connectors/tree/master/gcs). `gcs.bucket` is required and must be a bucket URI such as `gs://your-bucket`. All `fs.gs.*` keys are passed to the connector unchanged.

If you use a service account key file, you can config like this:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: gcs
          gcs.bucket: gs://your-bucket
          fs.gs.project.id: your-project-id
          fs.gs.auth.service.account.json.keyfile: /path/to/service-account-key.json
```

If no key file is configured, the connector uses Application Default Credentials, so on GKE with Workload Identity (or on a GCE VM with an attached service account) only the bucket is needed:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: gcs
          gcs.bucket: gs://your-bucket
```

The identity needs read, write and delete permission on the bucket objects, for example the `roles/storage.objectAdmin` role on the bucket.

Please add the following jar to the lib directory:
- [gcs-connector-hadoop3-2.2.33-shaded.jar](https://mvnrepository.com/artifact/com.google.cloud.bigdataoss/gcs-connector/hadoop3-2.2.33)

Note: renames use the GCS object move API by default. Services that do not implement it, such as the `fake-gcs-server` emulator, need `fs.gs.operation.move.enable: false`, which makes the connector fall back to copy and delete.

#### S3

S3 based hdfs-file you can refer [hadoop s3 docs](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html) to config s3.

Except when interacting with public S3 buckets, the S3A client needs the credentials needed to interact with buckets.
The client supports multiple authentication mechanisms and can be configured as to which mechanisms to use, and their order of use. Custom implementations of com.amazonaws.auth.AWSCredentialsProvider may also be used.
If you used SimpleAWSCredentialsProvider (can be obtained from the Amazon Security Token Service), these consist of an access key, a secret key.
You can config like this:

```yaml

seatunnel:
    engine:
        checkpoint:
            interval: 6000
            timeout: 7000
            storage:
                type: hdfs
                max-retained: 3
                plugin-config:
                  namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
                  storage.type: s3
                  s3.bucket: s3a://your-bucket
                  fs.s3a.access.key: your-access-key
                  fs.s3a.secret.key: your-secret-key
                  fs.s3a.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
                    

```

To read credentials from environment variables instead, remove `fs.s3a.access.key` and
`fs.s3a.secret.key` and configure:

```yaml
                  storage.type: s3
                  s3.bucket: s3a://your-bucket
                  fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider
```

`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` must be available to every master and worker.
Temporary credentials additionally use `AWS_SESSION_TOKEN`.

If you used `InstanceProfileCredentialsProvider`, which supports use of instance profile credentials if running in an EC2 VM, you can check [iam-roles-for-amazon-ec2](https://docs.aws.amazon.com/zh_cn/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html).
You can config like this:

```yaml

seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: s3
          s3.bucket: s3a://your-bucket
          fs.s3a.endpoint: your-endpoint
          fs.s3a.aws.credentials.provider: com.amazonaws.auth.InstanceProfileCredentialsProvider
```


Checkpoint storage differs from the S3File source and sink: values under `plugin-config` are passed directly to Hadoop configuration and are not limited by S3File option validation. With the AWS SDK v1 bundled in the current distribution, `com.amazonaws.auth.DefaultAWSCredentialsProviderChain` can read environment, profile, ECS container, and EC2 instance profile credentials. For an ECS task role, you can also select the container provider explicitly:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: s3
          s3.bucket: s3a://your-bucket
          fs.s3a.endpoint: your-endpoint
          fs.s3a.aws.credentials.provider: com.amazonaws.auth.ContainerCredentialsProvider
```

For Kubernetes or EKS nodes backed by EC2, use `com.amazonaws.auth.InstanceProfileCredentialsProvider` as shown above and grant the node role only the required bucket and prefix permissions.

The AWS SDK v1 bundled with the current checkpoint-storage dependencies does not contain `WebIdentityTokenCredentialsProvider`, so EKS IRSA is not supported. Do not configure an IRSA provider unless the runtime dependencies have been upgraded and validated together.

If `Factory initialize failed` or `ClassNotFoundException` appears, verify the provider class name and confirm that every master and worker accessing checkpoint storage has the required Hadoop/AWS jars.

**Container environments**: Checkpoint storage passes `fs.s3a.*` configuration keys directly to Hadoop without any connector-level enum restriction, so any S3A credential provider class available on the classpath can be used. This includes container-oriented providers such as `com.amazonaws.auth.ContainerCredentialsProvider` (ECS task role) and `com.amazonaws.auth.DefaultAWSCredentialsProviderChain`. For EKS deployments, the EC2 node instance role is recommended. EKS IRSA (`WebIdentityTokenCredentialsProvider`) is not available in the bundled AWS SDK v1.x (1.11.271) and requires adding a newer AWS SDK v1.x JAR to `${SEATUNNEL_HOME}/lib` on all nodes.

If you want to use Minio that supports the S3 protocol as checkpoint storage, you should configure it this way:

```yaml

seatunnel:
  engine:
    checkpoint:
      interval: 10000
      timeout: 60000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: s3
          fs.s3a.access.key: xxxxxxxxx # Access Key  of MinIO
          fs.s3a.secret.key: xxxxxxxxxxxxxxxxxxxxx # Secret Key of MinIO
          fs.s3a.endpoint: http://127.0.0.1:9000 # Minio HTTP service access address
          fs.s3a.path.style.access: true
          s3.bucket: s3a://test # test is the bucket name which  storage the checkpoint file
          fs.s3a.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
       # important: The user of this key needs to have write permission for the bucket, otherwise an exception of 403 will be returned
```

For additional reading on the Hadoop Credential Provider API, you can see: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

#### HDFS

if you use HDFS, you can config like this:

```yaml
seatunnel:
  engine:
    checkpoint:
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: hdfs://localhost:9000
          # if you used kerberos, you can config like this:
          kerberosPrincipal: your-kerberos-principal
          kerberosKeytabFilePath: your-kerberos-keytab
          # if you need hdfs-site config, you can config like this:
          hdfs_site_path: /path/to/your/hdfs_site_path
```

if HDFS is in HA mode , you can config like this:

```yaml
seatunnel:
  engine:
    checkpoint:
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: hdfs://usdp-bing
          seatunnel.hadoop.dfs.nameservices: usdp-bing
          seatunnel.hadoop.dfs.ha.namenodes.usdp-bing: nn1,nn2
          seatunnel.hadoop.dfs.namenode.rpc-address.usdp-bing.nn1: usdp-bing-nn1:8020
          seatunnel.hadoop.dfs.namenode.rpc-address.usdp-bing.nn2: usdp-bing-nn2:8020
          seatunnel.hadoop.dfs.client.failover.proxy.provider.usdp-bing: org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider

```

if HDFS has  some other configs in `hdfs-site.xml` or `core-site.xml` , just set HDFS config by using  `seatunnel.hadoop.`  prefix.

#### LocalFile

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: file:/// # Ensure that the directory has written permission 

```

### Enable cache

When storage:type is hdfs, cache is disabled by default. If you want to enable it, set `disable.cache: false`

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: hdfs
          disable.cache: false
          fs.defaultFS: hdfs:///

```

or

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 6000
      timeout: 7000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # checkpoint storage parent path, the default value is /seatunnel/checkpoint/
          storage.type: hdfs
          disable.cache: false
          fs.defaultFS: file:///
```

### Restoring from an unreadable checkpoint

With the `localfile` and `hdfs` storage types (including the OSS, COS, GCS and S3 configurations of `hdfs`), the engine lists the completed checkpoints of a pipeline by file name and restores the newest one. It considers both the per-pipeline checkpoint files (v1) and the `chk-<id>/_metadata` directories of the chunked format (v2). Candidates are ordered newest first as follows:

- v1 checkpoint files by the write time in their file name, not by checkpoint id, because a run restored from an older checkpoint reuses lower ids.
- Committed v2 checkpoints by checkpoint id, from highest to lowest.
- When both formats are present, the two lists are merged by checkpoint id: the next candidate is the one with the higher id of the two, and v2 comes first on a tie. Write times are not compared across formats, so a v1 file written after a v2 checkpoint with a higher id is ordered after it.

The production checkpoint writer currently writes only v1 files, so a directory holds v2 checkpoints only if they were written by another tool.

- **Corrupt content**: if the newest checkpoint's content is invalid, the restore fails. Invalid content means the file fails its length or CRC32 check, cannot be deserialized, or holds the checkpoint of another job, pipeline or checkpoint id. The restore does not fall back to an older checkpoint: every run of a job keeps its checkpoint files in the same directory, a run restored from an older checkpoint reuses the checkpoint ids of the run it replaces, and nothing on storage proves which run an older checkpoint belongs to, so it could resume the wrong run. Repair or remove the corrupt checkpoint, or restore the job from a savepoint you choose.
- **Read failure**: if a checkpoint file exists but cannot be read, for example because of a network error or missing permissions, the restore fails. It does not fall back to an older checkpoint, because the file may be intact and an older checkpoint would replay data. Fix the storage and restore the job again.
- **Nothing valid**: if completed checkpoints exist but all of them are corrupt, the restore fails instead of starting the job from the beginning.
- **Savepoints**: a restore from a savepoint or checkpoint uses the same order as above and selects the first checkpoint of the requested type. If a corrupt checkpoint comes before it in that order, its type cannot be known, so it may be the requested one, and the older one may belong to a superseded run. The restore then fails instead of using an older one or starting from the beginning.
- **Checkpoint ids**: after a restore, new checkpoint ids continue after the restored checkpoint, as before. They also stay above every committed v2 checkpoint id on storage, including ids of corrupt v2 checkpoints, because a v2 checkpoint id cannot be written twice.

Each chunk file is written once under a unique name, and the checkpoint metadata records its location, length and CRC32. On restore, a chunk outside the directory of its own checkpoint, or one whose length, checksum or state size does not match, is rejected as corrupt. Chunks are read by the worker that restores the task, after the checkpoint was selected by its metadata: a corrupt or unreadable chunk fails that task's restore and the job fails over. Another checkpoint is not selected instead.
