---
sidebar_position: 7
---

# 检查点存储

## 简介

检查点是一种容错恢复机制。这种机制确保程序在运行时，即使突然遇到异常，也能自行恢复。

### 检查点存储

SeaTunnel Engine支持以下检查点存储类型:

- HDFS (OSS,COS,S3,GCS,HDFS,LocalFile)
- LocalFile (本地)，(已弃用: 使用HDFS(LocalFile)替代).

我们使用微内核设计模式将检查点存储模块从引擎中分离出来。这允许用户实现他们自己的检查点存储模块。

`checkpoint-storage-api`是检查点   存储模块API，它定义了检查点存储模块的接口。

如果你想实现你自己的检查点存储模块，你需要实现`CheckpointStorage`并提供相应的`CheckpointStorageFactory`实现。

### 检查点存储配置

`seatunnel-server`模块的配置在`seatunnel.yaml`文件中。

```yaml

seatunnel:
    engine:
        checkpoint:
            storage:
                type: hdfs # 检查点存储的插件名称，支持hdfs(S3, local, hdfs), 默认为localfile (本地文件), 但这种方式已弃用
                # 插件配置
                plugin-config: 
                  namespace: #检查点存储父路径，默认值为/seatunnel/checkpoint/
                  K1: V1 # 插件其它配置
                  K2: V2 # 插件其它配置  
```

注意: namespace必须以"/"结尾。

#### 使用环境变量提供凭据

对象存储凭据可以由云 SDK 从环境变量读取。配置对应的凭据 Provider，并且不要在
`seatunnel.yaml` 中写入 Access Key 或 Secret Key：

| `storage.type` | 凭据 Provider 配置项 | Provider 类 | 环境变量 |
| --- | --- | --- | --- |
| `s3` | `fs.s3a.aws.credentials.provider` | `com.amazonaws.auth.EnvironmentVariableCredentialsProvider` | `AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY`，临时凭据可选 `AWS_SESSION_TOKEN` |
| `oss` | `fs.oss.credentials.provider` | `com.aliyun.oss.common.auth.EnvironmentVariableCredentialsProvider` | `OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET`，临时凭据可选 `OSS_SESSION_TOKEN` |
| `cos` | `fs.cosn.credentials.provider` | `org.apache.hadoop.fs.cosn.auth.EnvironmentVariableCredentialsProvider` | `COSN_SECRET_ID`、`COSN_SECRET_KEY` |

环境变量名和 Provider 实现由底层 Hadoop 文件系统和云 SDK 固定。请将环境变量注入所有访问
检查点存储的 SeaTunnel 进程。原有的静态凭据和云平台原生身份认证方式仍然兼容。

GCS 不使用上述凭据 Provider 配置项，而是使用 Application Default Credentials。需要密钥文件时
可设置 `GOOGLE_APPLICATION_CREDENTIALS`，也可以使用 Workload Identity 等 ADC 机制。

#### OSS

阿里云OSS是基于hdfs-file，所以你可以参考[Hadoop OSS文档](https://hadoop.apache.org/docs/stable/hadoop-aliyun/tools/hadoop-aliyun/index.html)来配置oss.

OSS buckets交互外，oss客户端需要与buckets交互所需的凭据。
客户端支持多种身份验证机制，并且可以配置使用哪种机制及其使用顺序。也可以使用of org.apache.hadoop.fs.aliyun.oss.AliyunCredentialsProvider的自定义实现。
如果您使用AliyunCredentialsProvider(可以从阿里云访问密钥管理中获得)，它们包括一个access key和一个secret key。
你可以这样配置:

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: oss
          oss.bucket: oss://your-bucket
          fs.oss.accessKeyId: your-access-key
          fs.oss.accessKeySecret: your-secret-key
          fs.oss.endpoint: endpoint address
```

如果要使用环境变量提供凭据，请删除 `fs.oss.accessKeyId` 和 `fs.oss.accessKeySecret`，并选择
环境变量 Provider。`OSS_ACCESS_KEY_ID` 和 `OSS_ACCESS_KEY_SECRET` 必须对所有 master 和
worker 可见：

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

有关Hadoop Credential Provider API的更多信息，请参见: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

阿里云OSS凭证提供程序实现见: [验证凭证提供](https://github.com/aliyun/aliyun-oss-java-sdk/tree/master/src/main/java/com/aliyun/oss/common/auth)

#### COS

腾讯云COS基于hdfs-file，所以你可以参考[Hadoop COS文档](https://hadoop.apache.org/docs/stable/hadoop-cos/cloud-storage/)来配置COS.

除了与公共COS buckets交互之外，COS客户端需要与buckets交互所需的凭据。
客户端支持多种身份验证机制，并且可以配置使用哪种机制及其使用顺序。也可以使用com.qcloud.cos.auth.COSCredentialsProvider的自定义实现。
如果您使用SimpleCredentialsProvider(可以从腾讯云API密钥管理中获得)，它们包括一个secretId和一个secretKey。
您可以这样配置:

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: cos
          cos.bucket: cosn://your-bucket
          fs.cosn.credentials.provider: org.apache.hadoop.fs.cosn.auth.SimpleCredentialsProvider
          fs.cosn.userinfo.secretId: your-secretId
          fs.cosn.userinfo.secretKey: your-secretKey
          fs.cosn.bucket.region: your-region
```

如果要使用环境变量提供凭据，请删除静态的 `secretId` 和 `secretKey`，并配置：

```yaml
          storage.type: cos
          cos.bucket: cosn://your-bucket
          fs.cosn.bucket.region: your-region
          fs.cosn.credentials.provider: org.apache.hadoop.fs.cosn.auth.EnvironmentVariableCredentialsProvider
```

`COSN_SECRET_ID` 和 `COSN_SECRET_KEY` 必须对所有 master 和 worker 可见。

有关Hadoop Credential Provider API的更多信息，请参见: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

腾讯云COS相关配置可参考：[Tencent Hadoop-COS文档](https://doc.fincloud.tencent.cn/tcloud/Storage/COS/846365/hadoop)

使用前请将如下jar添加到lib目录下：
- [hadoop-cos-3.4.1.jar](https://mvnrepository.com/artifact/org.apache.hadoop/hadoop-cos/3.4.1)
- [cos_api-bundle-5.6.69.jar](https://mvnrepository.com/artifact/com.qcloud/cos_api-bundle/5.6.69)
- [hadoop-shaded-guava-1.1.1.jar](https://mvnrepository.com/artifact/org.apache.hadoop.thirdparty/hadoop-shaded-guava/1.1.1)

#### GCS

Google Cloud Storage基于hdfs-file，使用[Hadoop GCS connector](https://github.com/GoogleCloudDataproc/hadoop-connectors/tree/master/gcs)。`gcs.bucket`为必填项，且必须是`gs://your-bucket`形式的bucket URI。所有`fs.gs.*`配置项都会原样传递给connector。

如果您使用服务账号密钥文件，可以这样配置:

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: gcs
          gcs.bucket: gs://your-bucket
          fs.gs.project.id: your-project-id
          fs.gs.auth.service.account.json.keyfile: /path/to/service-account-key.json
```

如果未配置密钥文件，connector会使用Application Default Credentials，因此在启用Workload Identity的GKE上（或绑定了服务账号的GCE虚拟机上）只需要配置bucket:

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: gcs
          gcs.bucket: gs://your-bucket
```

所使用的身份需要对bucket中的对象具有读、写和删除权限，例如在bucket上授予`roles/storage.objectAdmin`角色。

使用前请将如下jar添加到lib目录下：
- [gcs-connector-hadoop3-2.2.33-shaded.jar](https://mvnrepository.com/artifact/com.google.cloud.bigdataoss/gcs-connector/hadoop3-2.2.33)

注意：默认情况下重命名操作使用GCS对象move API。对于未实现该API的服务（例如`fake-gcs-server`模拟器），需要配置`fs.gs.operation.move.enable: false`，connector会改为先复制再删除。

#### S3

S3基于hdfs-file，所以你可以参考[Hadoop s3文档](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)来配置s3。

除了与公共S3 buckets交互之外，S3A客户端需要与buckets交互所需的凭据。
客户端支持多种身份验证机制，并且可以配置使用哪种机制及其使用顺序。也可以使用com.amazonaws.auth.AWSCredentialsProvider的自定义实现。
如果您使用SimpleAWSCredentialsProvider(可以从Amazon Security Token服务中获得)，它们包括一个access key和一个secret key。
您可以这样配置:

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
                  namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
                  storage.type: s3
                  s3.bucket: s3a://your-bucket
                  fs.s3a.access.key: your-access-key
                  fs.s3a.secret.key: your-secret-key
                  fs.s3a.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
                    

```

如果要从环境变量读取凭据，请删除 `fs.s3a.access.key` 和 `fs.s3a.secret.key`，并配置：

```yaml
                  storage.type: s3
                  s3.bucket: s3a://your-bucket
                  fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider
```

`AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY` 必须对所有 master 和 worker 可见；使用临时
凭据时还需要配置 `AWS_SESSION_TOKEN`。

如果您使用`InstanceProfileCredentialsProvider`，它支持在EC2 VM中运行时使用实例配置文件凭据，您可以检查[iam-roles-for-amazon-ec2](https://docs.aws.amazon.com/zh_cn/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html).
您可以这样配置:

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: s3
          s3.bucket: s3a://your-bucket
          fs.s3a.endpoint: your-endpoint
          fs.s3a.aws.credentials.provider: com.amazonaws.auth.InstanceProfileCredentialsProvider
```


Checkpoint 存储与 S3File source/sink 不同：`plugin-config` 下的值会直接传入 Hadoop configuration，不受 S3File 选项校验限制。使用当前发行包内置的 AWS SDK v1 类时，`com.amazonaws.auth.DefaultAWSCredentialsProviderChain` 可以读取环境变量、profile、ECS container 和 EC2 instance profile 凭据。对于 ECS task role，也可以显式选择 container provider：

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: s3
          s3.bucket: s3a://your-bucket
          fs.s3a.endpoint: your-endpoint
          fs.s3a.aws.credentials.provider: com.amazonaws.auth.ContainerCredentialsProvider
```

对于基于 EC2 的 Kubernetes 或 EKS 节点，可按上面的示例使用 `com.amazonaws.auth.InstanceProfileCredentialsProvider`，并仅向节点角色授予所需 bucket/prefix 的最小权限。

当前 checkpoint-storage 依赖内置的 AWS SDK v1 版本不包含 `WebIdentityTokenCredentialsProvider`，因此不支持 EKS IRSA。除非运行时依赖已经整体升级并完成验证，否则不要配置 IRSA provider。

如果遇到 `Factory initialize failed` 或 `ClassNotFoundException`，请检查 provider 类名，并确认所有访问 checkpoint 存储的 master/worker 都已加载所需的 Hadoop/AWS jar。

**容器环境**：检查点存储将 `fs.s3a.*` 配置键直接传递给 Hadoop，没有连接器级别的枚举限制，因此可以使用 classpath 上任何可用的 S3A 凭据提供程序类。这包括面向容器的提供程序，如 `com.amazonaws.auth.ContainerCredentialsProvider`（ECS 任务角色）和 `com.amazonaws.auth.DefaultAWSCredentialsProviderChain`。对于 EKS 部署，推荐使用 EC2 节点实例角色。EKS IRSA（`WebIdentityTokenCredentialsProvider`）在捆绑的 AWS SDK v1.x（1.11.271）中不可用，需要在所有节点的 `${SEATUNNEL_HOME}/lib` 中添加较新的 AWS SDK v1.x JAR。

有关Hadoop Credential Provider API的更多信息，请参见: [Credential Provider API](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/CredentialProviderAPI.html).

如果您想使用支持 S3 协议的 Minio 作为检查点存储，可以这样配置：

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: s3
          fs.s3a.access.key: xxxxxxxxx # MinIO 的 Access Key
          fs.s3a.secret.key: xxxxxxxxxxxxxxxxxxxxx # MinIO 的 Secret Key
          fs.s3a.endpoint: http://127.0.0.1:9000 # Minio HTTP 服务访问地址
          fs.s3a.path.style.access: true
          s3.bucket: s3a://test # test 为存储检查点文件的 bucket 名称
          fs.s3a.aws.credentials.provider: org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
       # 重要：该 key 的用户需要有 bucket 的写权限，否则会返回 403 异常
```

#### HDFS

如果您使用HDFS，您可以这样配置:

```yaml
seatunnel:
  engine:
    checkpoint:
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: hdfs://localhost:9000
          # 如果您使用kerberos，您可以这样配置:
          kerberosPrincipal: your-kerberos-principal
          kerberosKeytabFilePath: your-kerberos-keytab
          # 如果您需要 hdfs-site 配置，您可以这样配置:
          hdfs_site_path: /path/to/your/hdfs_site_path
```

如果HDFS是HA模式，您可以这样配置:

```yaml
seatunnel:
  engine:
    checkpoint:
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: hdfs://usdp-bing
          seatunnel.hadoop.dfs.nameservices: usdp-bing
          seatunnel.hadoop.dfs.ha.namenodes.usdp-bing: nn1,nn2
          seatunnel.hadoop.dfs.namenode.rpc-address.usdp-bing.nn1: usdp-bing-nn1:8020
          seatunnel.hadoop.dfs.namenode.rpc-address.usdp-bing.nn2: usdp-bing-nn2:8020
          seatunnel.hadoop.dfs.client.failover.proxy.provider.usdp-bing: org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider

```

如果HDFS在`hdfs-site.xml`或`core-site.xml`中有其他配置，只需使用`seatunnel.hadoop.`前缀设置HDFS配置即可。

#### 本地文件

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: hdfs
          fs.defaultFS: file:/// # 请确保该目录具有写权限

```

### 开启高速缓存

当storage:type为hdfs时，默认关闭cache。如果您想启用它，请设置为`disable.cache: false`。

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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: hdfs
          disable.cache: false
          fs.defaultFS: hdfs:/// # Ensure that the directory has written permission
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
          namespace: # 检查点存储父路径，默认值为/seatunnel/checkpoint/
          storage.type: hdfs
          disable.cache: false
          fs.defaultFS: file:/// 
```

### 从无法读取的检查点恢复

使用 `localfile` 和 `hdfs` 存储类型（包括基于 `hdfs` 的 OSS、COS、GCS 和 S3 配置）时，引擎先按文件名列出管道的已完成检查点，然后恢复最新的检查点。按管道保存的检查点文件（v1）和分块格式的 `chk-<id>/_metadata` 目录（v2）都会被考虑。候选检查点按以下规则从新到旧排序：

- v1 检查点文件按文件名中的写入时间排序，而不是按检查点 ID，因为从较旧检查点恢复的运行会复用较小的 ID。
- 已提交的 v2 检查点按检查点 ID 从大到小排序。
- 两种格式同时存在时，两个列表按检查点 ID 合并：下一个候选是两者中 ID 较大的一个，ID 相同时 v2 在前。不同格式之间不比较写入时间，因此在 ID 更大的 v2 检查点之后写入的 v1 文件排在它之后。

目前生产环境的检查点写入只写 v1 文件，因此只有当 v2 检查点由其他工具写入时，目录中才会存在 v2 检查点。

- **内容损坏**：如果最新检查点的内容无效，恢复会失败。内容无效是指文件未通过长度或 CRC32 校验、无法反序列化，或者其中保存的是其他作业、管道或检查点 ID 的检查点。恢复不会回退到较旧的检查点：作业的每次运行都把检查点文件保存在同一目录中，从较旧检查点恢复的运行会复用被其取代的运行的检查点 ID，而存储上没有任何信息能证明较旧的检查点属于哪次运行，因此回退可能会从错误的运行继续。请修复或删除已损坏的检查点，或者从您指定的保存点恢复作业。
- **读取失败**：如果检查点文件存在但无法读取（例如网络错误或权限不足），恢复会失败，不会回退到较旧的检查点，因为该文件可能是完好的，而恢复较旧的检查点会导致数据重放。请修复存储后重新恢复作业。
- **没有有效检查点**：如果存在已完成的检查点但全部已损坏，恢复会失败，而不是从头开始运行作业。
- **保存点**：从保存点或检查点恢复作业时按与上述相同的顺序，选择第一个所请求类型的检查点。如果在该顺序中有已损坏的检查点排在它之前，由于无法得知其类型，它可能正是所请求的检查点，而较旧的检查点可能属于已被取代的运行。此时恢复会失败，而不是使用较旧的检查点或从头开始。
- **检查点 ID**：恢复后，新的检查点 ID 与此前一样从所恢复的检查点之后继续；同时还会大于存储上所有已提交的 v2 检查点 ID（包括已损坏 v2 检查点的 ID），因为同一个 v2 检查点 ID 不能被写入两次。

每个分块文件以唯一的文件名只写入一次，检查点元数据会记录其位置、长度和 CRC32。恢复时，位于其所属检查点目录之外的分块，或者长度、校验和、状态大小不匹配的分块，都会被视为已损坏并拒绝读取。分块由恢复该任务的工作节点读取，此时检查点已根据其元数据被选定：已损坏或无法读取的分块会使该任务恢复失败，作业随之进行故障转移，而不会改为选择其他检查点。
