---
slug: /connectors/sink
sidebar_position: 1
---

# 数据目的地连接器

当你的第一个问题是“SeaTunnel 要把数据写到哪里”时，就先看这一页。更好的顺序是先按目标系统找到合适的 Sink，再确认写入保证、表行为、驱动依赖，以及连接器特定的投递约束。

## 能力矩阵

| 标记 | 含义 |
|:-:|---|
| ✓ | 支持 |
| ✗ | 不支持 |
| – | 连接器文档中未声明 |

下表中的勾选状态来源于每个连接器文档中的 Key Features 声明。

## 关系型数据库（JDBC）

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Databend](Databend.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [DB2](DB2.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [DuckDB](DuckDB.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Greenplum](Greenplum.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [JDBC](Jdbc.md) | – | – | ✓ | – | – | – |
| [Kingbase](Kingbase.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [MySQL](Mysql.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [OceanBase](OceanBase.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Oracle](Oracle.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Phoenix](Phoenix.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [PostgreSql](PostgreSql.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [SQLServer](SqlServer.md) | – | – | ✓ | – | – | – |
| [Tablestore](Tablestore.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [TDengine](TDengine.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Vertica](Vertica.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## OLAP 与数仓

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [BigQuery](BigQuery.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Clickhouse](Clickhouse.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [ClickhouseFile](ClickhouseFile.md) | – | – | ✗ | – | – | – |
| [Cloudberry](Cloudberry.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Doris](Doris.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Druid](Druid.md) | – | – | ✗ | – | – | – |
| [Kudu](Kudu.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Maxcompute](Maxcompute.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Redshift](Redshift.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [S3Redshift](S3-Redshift.md) | – | – | ✓ | – | – | – |
| [SelectDB Cloud](SelectDB-Cloud.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Snowflake](Snowflake.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [StarRocks](StarRocks.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## 湖仓与文件

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [BosFile](BosFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [CosFile](CosFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [DeepLake](DeepLake.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [FtpFile](FtpFile.md) | – | – | ✓ | – | – | – |
| [GcsFile](GcsFile.md) | ✓ | – | ✓ | ✓ | ✓ | ✓ |
| [Hdfs文件](HdfsFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Hive](Hive.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Http](Http.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Hudi](Hudi.md) | – | – | ✗ | – | – | – |
| [Apache Iceberg](Iceberg.md) | – | – | – | ✓ | ✓ | ✓ |
| [Lance](Lance.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [LocalFile](LocalFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [ObsFile](ObsFile.md) | – | – | ✓ | – | – | – |
| [OssFile](OssFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [OssJindoFile](OssJindoFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Paimon](Paimon.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [S3File](S3File.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [SftpFile](SftpFile.md) | – | – | ✓ | – | – | – |
| [SmbFile](SmbFile.md) | – | – | ✓ | – | – | – |

## 消息队列与流

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [ActiveMQ](Activemq.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [AmazonSqs](AmazonSqs.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [AzureQueueStorage](AzureQueueStorage.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [DataHub](Datahub.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Fluss](Fluss.md) | – | – | ✗ | – | – | – |
| [GooglePubSub](GooglePubSub.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Kafka](Kafka.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [MQTT](Mqtt.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [NatsJetStream](NatsJetStream.md) | – | – | ✗ | – | – | – |
| [Pulsar](Pulsar.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [RabbitMQ](Rabbitmq.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [RocketMQ](RocketMQ.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Socket](Socket.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Syslog](Syslog.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |

## NoSQL、搜索与向量

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Aerospike](Aerospike.md) | – | – | ✗ | – | – | – |
| [AmazonDynamoDB](AmazonDynamoDB.md) | – | – | ✗ | – | – | – |
| [Cassandra](Cassandra.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Couchbase](Couchbase.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [INFINI Easysearch](Easysearch.md) | ✓ | – | ✗ | ✓ | ✓ | ✓ |
| [Elasticsearch](Elasticsearch.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [GoogleBigtable](GoogleBigtable.md) | ✓ | – | ✗ | ✓ | ✗ | ✗ |
| [Hbase](Hbase.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [HugeGraph Sink Connector](HugeGraph.md) | ✓ | – | ✗ | ✓ | ✓ | ✓ |
| [InfluxDB](InfluxDB.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [IoTDB](IoTDB.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [IoTDBv2](IoTDBv2.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [Mem0](Mem0.md) | – | – | – | – | – | – |
| [Milvus](Milvus.md) | ✓ | – | ✓ | ✓ | ✓ | ✓ |
| [MongoDB](MongoDB.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [NebulaGraph](NebulaGraph.md) | ✓ | – | ✗ | ✓ | ✓ | ✓ |
| [Neo4j](Neo4j.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Prometheus](Prometheus.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Qdrant](Qdrant.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Redis](Redis.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Solr](Solr.md) | – | – | ✗ | – | – | – |
| [Typesense](Typesense.md) | ✓ | ✓ | ✗ | ✓ | ✗ | ✗ |

## 通知与 SaaS

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Airtable](Airtable.md) | – | – | ✗ | – | – | – |
| [钉钉](DingTalk.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Email](Email.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Enterprise WeChat](Enterprise-WeChat.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [飞书](Feishu.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Firebase](Firebase.md) | ✓ | – | ✗ | – | – | – |
| [GoogleFirestore](GoogleFirestore.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [GraphQL](GraphQL.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Jira](Jira.md) | – | – | ✗ | – | – | – |
| [Salesforce](Salesforce.md) | – | – | – | ✓ | ✓ | ✓ |
| [SensorsData](SensorsData.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Sentry](Sentry.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Slack](Slack.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Sls](Sls.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Zendesk](Zendesk.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## 协议与脚本

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [SNMP](SNMP.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |

## 内置（演示与测试）

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Assert](Assert.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Console](Console.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## 常用下一步

- [Sink 常用选项](./common-options/sink-common-options.md)
- [连接器常见问题](./connector-faq.md)
- [连接器隔离依赖加载](./connector-isolated-dependency.md)
