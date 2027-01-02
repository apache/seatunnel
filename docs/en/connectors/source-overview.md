---
slug: /connectors/source
sidebar_position: 1
---

# Source Connectors

Use this page when your first question is "where should SeaTunnel read data from?" Start by matching your external system, then verify plugin installation, driver dependencies, and whether the connector supports batch, streaming, or CDC behavior that your job needs.

## Capability Matrix

| Mark | Meaning |
|:-:|---|
| ✓ | supported |
| ✗ | not supported |
| – | not declared in the connector doc |

The check states below are taken from the Key Features declaration in each connector doc.

## CDC

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Relational Databases (JDBC)

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## OLAP & Warehouses

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Lakehouse & Files

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Messaging & Streaming

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## NoSQL, Search & Vector

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## SaaS & API

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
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

## Networking & Scripting

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [EdgeSocket](EdgeSocket.md) | ✗ | ✓ | ✗ | – | – | – |
| [Python](Python.md) | ✓ | ✗ | ✗ | – | – | – |
| [SNMP](SNMP.md) | ✓ | ✓ | – | ✓ | ✓ | ✓ |
| [Socket](Socket.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |
| [UDP](UDP.md) | – | – | – | – | – | – |
| [WebSocket](WebSocket.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |

## Built-in (Demo & Testing)

| Connector | Batch | Streaming | Exactly-Once | Zeta | Flink | Spark |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| [FakeSource](FakeSource.md) | ✓ | ✓ | ✗ | ✓ | ✓ | ✓ |

## Useful Next Pages

- [Source Common Options](./common-options/source-common-options.md)
- [CDC Production Cookbook](./cdc-production-cookbook.md)
- [Connector FAQ](./connector-faq.md)
