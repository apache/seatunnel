---
slug: /connectors/source
sidebar_position: 1
---

# 数据来源连接器

当你的第一个问题是“SeaTunnel 要从哪里读取数据”时，就先看这一页。更好的顺序是先按外部系统找到合适的 Source，再确认插件安装、驱动依赖，以及当前任务是否需要批处理、流处理或 CDC 语义。

## 能力矩阵

| 标记 | 含义 |
|:-:|---|
| ✓ | 支持 |
| ✗ | 不支持 |
| – | 连接器文档中未声明 |

下表中的勾选状态来源于每个连接器文档中的 Key Features 声明。

## CDC（实时变更捕获）

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [DB2 CDC](DB2-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [MongoDB CDC](MongoDB-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [MySQL CDC](MySQL-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [OceanBase CDC](OceanBase-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [Opengauss CDC](Opengauss-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [Oracle CDC](Oracle-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [PostgreSQL CDC](PostgreSQL-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [SQL Server CDC](SqlServer-CDC.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✗ |
| [TiDB CDC](TiDB-CDC.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✗ |
| [Vitess CDC](Vitess-CDC.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✗ |

## 关系型数据库（JDBC）

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Databend](Databend.md) | ✓ | ✗ | – | ✓ | ✓ | ✓ |
| [DB2](DB2.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [DuckDB](DuckDB.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Greenplum](Greenplum.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [JDBC](Jdbc.md) | ✓ | ✗ | ✓ | – | – | – |
| [Kingbase](Kingbase.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [MySQL](Mysql.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [OceanBase](OceanBase.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [OpenMldb](OpenMldb.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Oracle](Oracle.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Phoenix](Phoenix.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [PostgreSQL](PostgreSQL.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [SQL Server](SqlServer.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Sybase](Sybase.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Tablestore](Tablestore.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [TDengine](TDengine.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Vertica](Vertica.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |

## OLAP 与数仓

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [BigQuery](BigQuery.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Clickhouse](Clickhouse.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Cloudberry](Cloudberry.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Doris](Doris.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Kudu](Kudu.md) | ✓ | – | ✗ | ✓ | ✓ | ✓ |
| [Maxcompute](Maxcompute.md) | – | – | – | ✓ | ✓ | ✓ |
| [Redshift](Redshift.md) | ✓ | – | ✓ | – | – | – |
| [Snowflake](Snowflake.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [StarRocks](StarRocks.md) | ✓ | ✗ | ✗ | – | – | – |

## 湖仓与文件

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [BosFile](BosFile.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [CosFile](CosFile.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [FtpFile](FtpFile.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [GcsFile](GcsFile.md) | ✓ | – | ✓ | ✓ | ✓ | ✓ |
| [HdfsFile](HdfsFile.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Hive](Hive.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [HiveJdbc](HiveJdbc.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Http](Http.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Linear](Http-Linear.md) | ✓ | ✗ | ✗ | – | – | – |
| [Hudi](Hudi.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Apache Iceberg](Iceberg.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [LocalFile](LocalFile.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [ObsFile](ObsFile.md) | ✓ | ✗ | ✓ | – | – | – |
| [OssFile](OssFile.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [OssJindoFile](OssJindoFile.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Paimon](Paimon.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [S3File](S3File.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [SftpFile](SftpFile.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [SmbFile](SmbFile.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |

## 消息队列与流

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [ActiveMQ](Activemq.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [AmazonSqs](AmazonSqs.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [AzureEventHubs](AzureEventHubs.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [AzureQueueStorage](AzureQueueStorage.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Fluss](Fluss.md) | ✓ | ✓ | ✓ | – | – | – |
| [GooglePubSub](GooglePubSub.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Jms](Jms.md) | ✗ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Kafka](Kafka.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [MQTT](Mqtt.md) | ✗ | ✓ | ✗ | – | – | – |
| [Apache Pulsar](Pulsar.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [RabbitMQ](Rabbitmq.md) | ✗ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [RocketMQ](RocketMQ.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

## NoSQL、搜索与向量

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [AmazonDocumentDB](AmazonDocumentDB.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [AmazonDynamoDB](AmazonDynamoDB.md) | ✓ | ✗ | ✗ | – | – | – |
| [AzureCosmosDB](AzureCosmosDB.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Cassandra](Cassandra.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Couchbase](Couchbase.md) | – | – | – | – | – | – |
| [Easysearch](Easysearch.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Elasticsearch](Elasticsearch.md) | ✓ | ✗ | ✗ | – | – | – |
| [GoogleBigtable](GoogleBigtable.md) | ✓ | ✗ | ✗ | ✓ | ✗ | ✗ |
| [Hbase](Hbase.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [HugeGraph Source Connector](HugeGraph.md) | ✓ | – | – | ✓ | ✓ | ✓ |
| [InfluxDB](InfluxDB.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [IoTDB](IoTDB.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [IoTDBv2](IoTDBv2.md) | ✓ | ✗ | ✓ | ✓ | ✓ | ✓ |
| [Milvus](Milvus.md) | ✓ | – | ✗ | ✓ | ✓ | ✓ |
| [MongoDB](MongoDB.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Neo4j](Neo4j.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Prometheus](Prometheus.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |
| [Qdrant](Qdrant.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Redis](Redis.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Typesense](Typesense.md) | ✓ | ✗ | ✗ | ✓ | ✗ | ✗ |

## SaaS 与 API

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Aha](Aha.md) | – | – | – | – | – | – |
| [Airtable](Airtable.md) | ✓ | ✗ | ✗ | – | – | – |
| [Amplitude](Amplitude.md) | – | – | – | – | – | – |
| [Http-Asana](Asana.md) | – | – | – | – | – | – |
| [AWS CloudTrail](AwsCloudTrail.md) | – | – | – | – | – | – |
| [CleverTap](CleverTap.md) | ✓ | ✓ | ✗ | – | – | – |
| [Datadog](Datadog.md) | – | – | – | – | – | – |
| [FacebookAds](FacebookAds.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Firebase](Firebase.md) | – | – | – | – | – | – |
| [Http-Freshdesk](Freshdesk.md) | – | – | – | – | – | – |
| [Github](Github.md) | ✓ | ✓ | ✗ | – | – | – |
| [Gitlab](Gitlab.md) | ✓ | ✗ | ✗ | – | – | – |
| [Http-Gong](Gong.md) | – | – | – | – | – | – |
| [GoogleAds](GoogleAds.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [GoogleAnalytics4](GoogleAnalytics4.md) | – | – | – | – | – | – |
| [GoogleSearchConsole](GoogleSearchConsole.md) | – | – | – | – | – | – |
| [GoogleSheets](GoogleSheets.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [GraphQL](GraphQL.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |
| [Http-Intercom](Intercom.md) | – | – | – | – | – | – |
| [Jira](Jira.md) | ✓ | ✗ | ✗ | – | – | – |
| [Klaviyo](Klaviyo.md) | ✓ | ✓ | ✗ | – | – | – |
| [Lemlist](Lemlist.md) | ✓ | ✓ | ✗ | – | – | – |
| [Http-Mailchimp](Mailchimp.md) | – | – | – | – | – | – |
| [Matomo](Matomo.md) | – | – | – | – | – | – |
| [My Hours](MyHours.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Notion](Notion.md) | ✓ | ✓ | ✗ | – | – | – |
| [OneSignal](OneSignal.md) | ✓ | ✓ | ✗ | – | – | – |
| [Open Data DC](OpenDataDC.md) | – | – | – | – | – | – |
| [PayPal](PayPal.md) | – | – | – | – | – | – |
| [Persistiq](Persistiq.md) | ✓ | ✗ | ✗ | – | – | – |
| [PostHog](PostHog.md) | ✓ | ✗ | ✗ | – | – | – |
| [Salesforce](Salesforce.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |
| [Sentry](Sentry.md) | – | – | – | – | – | – |
| [Shopify](Shopify.md) | ✓ | ✗ | ✗ | – | – | – |
| [Slack](Slack.md) | – | – | – | – | – | – |
| [Sls](Sls.md) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| [Http-Splunk Source Connector](Splunk.md) | – | – | – | – | – | – |
| [Stripe](Stripe.md) | ✓ | ✗ | ✗ | – | – | – |
| [TikTokAds](TikTokAds.md) | – | – | – | – | – | – |
| [Http-Typeform](Typeform.md) | – | – | – | – | – | – |
| [Web3j](Web3j.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [WooCommerce](WooCommerce.md) | – | – | – | – | – | – |
| [WordPress](WordPress.md) | – | – | – | – | – | – |
| [Zendesk](Zendesk.md) | ✓ | ✗ | ✗ | ✓ | ✓ | ✓ |

## 协议与脚本

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [EdgeSocket](EdgeSocket.md) | ✗ | ✓ | ✗ | – | – | – |
| [Python](Python.md) | ✓ | ✗ | ✗ | – | – | – |
| [SNMP](SNMP.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |
| [Socket](Socket.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [UDP](UDP.md) | – | – | – | – | – | – |
| [WebSocket](WebSocket.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |

## 内置（演示与测试）

| 连接器 | 批处理 | 流处理 | 精确一次 | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [FakeSource](FakeSource.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |

## 常用下一步

- [Source 常用选项](./common-options/source-common-options.md)
- [CDC 生产实战手册](./cdc-production-cookbook.md)
- [连接器常见问题](./connector-faq.md)
