---
slug: /connectors/sink
sidebar_position: 1
---

# Sink Connectors

Use this page when your first question is "where should SeaTunnel write data?" Start by matching the target system, then verify write guarantees, table behavior, driver requirements, and any connector-specific delivery constraints.

## Capability Matrix

| Mark | Meaning |
|:-:|---|
| ✓ | supported |
| ✗ | not supported |
| – | not declared in the connector doc |

The check states below are taken from the Key Features declaration in each connector doc.

## Relational Databases (JDBC)

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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
| [SQL Server](SqlServer.md) | – | – | ✓ | – | – | – |
| [Tablestore](Tablestore.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [TDengine](TDengine.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Vertica](Vertica.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## OLAP & Warehouses

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Lakehouse & Files

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [BosFile](BosFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [CosFile](CosFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
| [DeepLake](DeepLake.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [FtpFile](FtpFile.md) | – | – | ✓ | – | – | – |
| [GcsFile](GcsFile.md) | ✓ | – | ✓ | ✓ | ✓ | ✓ |
| [HdfsFile](HdfsFile.md) | – | – | ✓ | ✓ | ✓ | ✓ |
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

## Messaging & Streaming

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## NoSQL, Search & Vector

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Notifications & SaaS

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Airtable](Airtable.md) | – | – | ✗ | – | – | – |
| [DingTalk](DingTalk.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Email](Email.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Enterprise WeChat](Enterprise-WeChat.md) | – | – | ✗ | ✓ | ✓ | ✓ |
| [Feishu](Feishu.md) | – | – | ✗ | ✓ | ✓ | ✓ |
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

## Networking & Scripting

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [SNMP](SNMP.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |

## Built-in (Demo & Testing)

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [Assert](Assert.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [Console](Console.md) | – | – | ✗ | ✓ | ✓ | ✓ |

## Useful Next Pages

- [Sink Common Options](./common-options/sink-common-options.md)
- [Connector FAQ](./connector-faq.md)
- [Connector Isolated Dependency Loading](./connector-isolated-dependency.md)
