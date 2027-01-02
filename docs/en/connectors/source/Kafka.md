import ChangeLog from '../changelog/connector-kafka.md';

# Kafka

> Kafka source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> Seatunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Description

Source connector for Apache Kafka.

### Connectivity dry-run

Zeta's `--dry-run connect` validates the Kafka source using only topic metadata. It uses the configured
`bootstrap.servers` and `kafka.config` security settings, checks explicit topics with `describeTopics`,
and resolves `pattern = true` with the same full-name matching as normal execution. Both
`tables_configs` and the legacy `table_list` are supported. Output schemas, including native fields,
Kafka header fields and event-time metadata, are inferred through the normal source configuration path.

Metadata requests share a 30-second time budget; a smaller `kafka.config.default.api.timeout.ms`
is honored. The request timeout is capped by this budget and client cleanup has a bounded wait.
As in normal Kafka startup, an explicitly configured API timeout must not be smaller than the
configured (or Kafka-default) `request.timeout.ms` before these dry-run limits are applied.
Client setup, including DNS and authentication-provider initialization, can take additional time.
Normal job execution and its timeouts are unchanged. No consumer or producer is created, no records
are read or written, no consumer offsets are accessed or committed, and missing topics are not created.

Successful validation proves metadata access, **not** permission to consume records, access a consumer
group, or deserialize actual messages. A pattern with no currently visible matches is allowed, as it
is at runtime; validation in that case checks topic listing only, not access to future topics.
Kafka sinks support a separate [metadata-only connectivity dry-run](../sink/Kafka.md#connectivity-dry-run),
which does not verify Produce or transaction permissions.

## Supported DataSource Info

In order to use the Kafka connector, the following dependencies are required.
They can be downloaded via install-plugin.sh or from the Maven central repository.

| Datasource | Supported Versions | Maven                                                                               |
|------------|--------------------|-------------------------------------------------------------------------------------|
| Kafka      | Universal          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-kafka) |

## Source Options

| Name                                | Type                                                                       | Required | Default                  | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
|-------------------------------------|----------------------------------------------------------------------------|----------|--------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| topic                               | String                                                                     | No       | -                        | Topic name(s) to read data from when the table is used as source. Required unless `tables_configs` or `table_list` is used. It also supports a comma-separated topic list like `topic-1,topic-2`.                                                                                                                                                                                                                                                                                 |
| tables_configs                      | List                                                                       | No       | -                        | Preferred multi-topic table configuration. Only one of `topic`, `tables_configs`, and `table_list` can be configured.                                                                                                                                                                                                                                                                                                                                                           |
| table_list                          | List                                                                       | No       | -                        | Deprecated compatibility option for multi-topic table configuration. Only one of `topic`, `tables_configs`, and `table_list` can be configured.                                                                                                                                                                                                                                                                                                                                  |
| bootstrap.servers                   | String                                                                     | Yes      | -                        | Comma separated list of Kafka brokers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| pattern                             | Boolean                                                                    | No       | false                    | If `pattern` is set to `true`,the regular expression for a pattern of topic names to read from. All topics in clients with names that match the specified regular expression will be subscribed by the consumer.                                                                                                                                                                                                                                                                                                                             |
| consumer.group                      | String                                                                     | No       | SeaTunnel-Consumer-Group | `Kafka consumer group id`, used to distinguish different consumer groups.                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| commit_on_checkpoint                | Boolean                                                                    | No       | true                     | If true, consumer offsets are committed only after a SeaTunnel checkpoint completes, and Kafka auto commit is disabled. If false, checkpoint commits are disabled and Kafka auto commit is enabled.                                                                                                                                                                                                                                                                                                                                           |
| poll.timeout                        | Long                                                                       | No       | 10000                    | The interval(millis) for poll messages.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| kafka.config                        | Map                                                                        | No       | -                        | In addition to the above necessary parameters that must be specified by the `Kafka consumer` client, users can also specify multiple `consumer` client non-mandatory parameters, covering [all consumer parameters specified in the official Kafka document](https://kafka.apache.org/documentation.html#consumerconfigs).                                                                                                                                                                                                                   |
| schema                              | Config                                                                     | No       | -                        | The structure of the data, including field names and field types. For more details, please refer to [Schema Feature](../../introduction/concepts/schema-feature.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| format                              | String                                                                     | No       | json                     | Data format. The default format is json. Optional text format, canal_json, debezium_json, compatible_kafka_connect_json, maxwell_json, ogg_json, avro , protobuf and native. If you use json or text format. The default field separator is ",". If you customize the delimiter, add the "field_delimiter" option.If you use canal format, please refer to [canal-json](../formats/canal-json.md) for details.If you use debezium format, please refer to [debezium-json](../formats/debezium-json.md) for details. Some format details please refer [formats](../formats/overview.md) |
| avro_schema                         | String                                                                     | No       | -                        | Effective when `format` is `avro`. Provides the writer Avro schema used to deserialize binary Avro messages whose record name, namespace, or union layout differs from the SeaTunnel schema.                                                                                                                                                                                                                                                                                                                                                                                       |
| key_converter_schema_enabled        | Boolean                                                                    | No       | true                     | Effective only when `format = compatible_kafka_connect_json`. Whether the Kafka Connect key converter carries its schema in the JSON payload.                                                                                                                                                                                                                                                                                                                                                        |
| value_converter_schema_enabled      | Boolean                                                                    | No       | true                     | Effective only when `format = compatible_kafka_connect_json`. Whether the Kafka Connect value converter carries its schema in the JSON payload.                                                                                                                                                                                                                                                                                                                                                       |
| avro_row_nullable                   | Boolean                                                                    | No       | false                    | Effective when `format` is `avro`. Set `true` when the producer wrote ROW fields as nullable Avro unions (the writer had `avro_row_nullable = true`), so a `null` ROW value can be decoded; the reader must match the writer. An explicit `avro_schema` stays authoritative for the wire layout. See [Avro format](../formats/avro.md#avro_row_nullable). When using `tables_configs` or `table_list`, set this option in each table entry. |
| format_error_handle_way             | String                                                                     | No       | fail                     | The processing method of data format error. The default value is fail, and the optional value is (fail, skip). When fail is selected, data format error will block and an exception will be thrown. When skip is selected, data format error will skip this line data.                                                                                                                                                                                                                                                                       |
| debezium_record_include_schema      | Boolean                                                                    | No       | true                     | Effective when `format` is `debezium_json`. Set whether Debezium records include schema information.                                                                                                                                                                                                                                                                                                                                                                            |
| debezium_record_table_filter        | Config                                                                     | No       | -                        | Used for filtering data in debezium format, only when the format is set to `debezium_json`. Please refer `debezium_record_table_filter` below                                                                                                                                                                                                                                                                                                                                                                                                |
| field_delimiter                     | String                                                                     | No       | ,                        | Customize the field delimiter for data format.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| bytes_encoding                      | Enum                                                                       | No       | UTF8                     | Only used when `format` is `text`. How BYTES values are represented: `UTF8` (plain text, bytes that are not valid UTF-8 are lost) or `BASE64` (every value can be restored). Use the same value for writing and reading, and do not use a Base64 character (letters, digits, `+`, `/`, `=`) as the field delimiter. An empty value is read as null in both modes.                                                                                                                                                                            |
| start_mode                          | StartMode[earliest],[group_offsets],[latest],[specific_offsets],[timestamp] | No       | group_offsets            | The initial consumption pattern of consumers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| start_mode.offsets                  | Config                                                                     | No       | -                        | The offset required for consumption mode to be specific_offsets.                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| start_mode.timestamp                | Long                                                                       | No       | -                        | The time required for consumption mode to be "timestamp".                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| start_mode.end_timestamp             | Long                                                                       | No       | -                        | The end time required for consumption mode to be "timestamp" in batch mode |
| partition-discovery.interval-millis | Long                                                                       | No       | -1                       | The interval for dynamically discovering topics and partitions.                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ignore_no_leader_partition          | Boolean                                                                    | No       | false                    | Whether to ignore partitions that have no leader. If set to true, partitions without a leader will be skipped during partition discovery. If set to false (default), the connector will include all partitions regardless of leader status. This is useful when dealing with Kafka clusters that may have temporary leadership issues.                                                                                                                                                                                                      |
| common-options                      |                                                                            | No       | -                        | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details                                                                                                                                                                                                                                                                                                                                                                                                                            |
| protobuf_message_name               | String                                                                     | No       | -                        | Effective when the format is set to protobuf, specifies the Message name                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| protobuf_schema                     | String                                                                     | No       | -                        | Effective when the format is set to protobuf, specifies the Schema definition                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| strip_schema_registry_header        | Boolean                                                                    | No       | false                    | Effective when the format is set to protobuf or avro. For protobuf, strips the Confluent Schema Registry header before deserialization. For avro, strips the fixed five-byte header (magic byte and schema ID); `avro_schema` is required when enabled, and no Schema Registry lookup is performed. |
| reader_cache_queue_size             | Integer                                                                     | No       | 2                        | The capacity of the fetcher-to-reader element queue. Each element is one `consumer.poll()` batch, not a single message. See [reader_cache_queue_size](#reader_cache_queue_size) for details. |
| kafka_headers_fields                | Array                                                                       | No       | -                        | Specify which Kafka message header keys to extract as row fields. Each header value is read as a STRING type and appended to the output row after the regular schema fields. Cannot be used with NATIVE format.                                                                                                                                                                                                    |

> On restore from checkpoint or savepoint, Kafka Source resumes from the checkpointed split offsets.
> `start_mode` and consumer-group offsets are only used for the first startup or for newly
> discovered partitions that do not have checkpointed state yet.

:::tip

Use `topic` for one topic or a comma-separated topic list. Use `tables_configs` when different topics need different schemas or formats. `topic`, `tables_configs`, and `table_list` are mutually exclusive.

:::

### reader_cache_queue_size

The maximum number of poll-result batches that the connector buffers between the fetcher thread and the reader thread.

:::tip

Each element in the queue is one complete `consumer.poll()` result, which may contain up to `max.poll.records` (default 500) messages.
When back-pressure occurs downstream, the queue may fill up, and the upper bound of messages held in memory is `reader_cache_queue_size × max.poll.records`.

:::

:::caution

When consuming large messages, a high value can lead to excessive heap usage. If you observe memory pressure, reduce this value or lower `max.poll.records` inside `kafka.config`.

:::

### debezium_record_table_filter

We can use `debezium_record_table_filter` to filter the data in the debezium format. The configuration is as follows:

```hocon
debezium_record_table_filter {
  database_name = "test" // null if not exists
  schema_name = "public" // null if not exists
  table_name = "products"
}
```

Only the data of the `test.public.products` table will be consumed.

## Metadata Support

The Kafka source automatically injects `ConsumerRecord.timestamp` into the SeaTunnel `EventTime` metadata when the value is non-negative. You can expose it as a normal field through the [Metadata transform](../../transforms/metadata.md) for downstream SQL or partitioning.

```hocon
source {
  Kafka {
    plugin_output = "kafka_raw"
    topic = "seatunnel_topic"
    bootstrap.servers = "localhost:9092"
    format = json
  }
}

transform {
  Metadata {
    plugin_input = "kafka_raw"
    plugin_output = "kafka_with_meta"
    metadata_fields {
      EventTime = kafka_ts # kafka_ts will contain ConsumerRecord.timestamp (ms)
    }
  }
  Sql {
    plugin_input = "kafka_with_meta"
    plugin_output = "kafka_enriched"
    query = "select *, FROM_UNIXTIME(kafka_ts/1000, 'yyyy-MM-dd', 'Asia/Shanghai') as pt from kafka_with_meta where kafka_ts >= 0"
  }
}
```

## Task Example

### Simple

> This example reads data from Kafka topics topic_1, topic_2, and topic_3 and prints it to the client. If you have not installed and deployed SeaTunnel yet, follow [Install SeaTunnel](../../getting-started/locally/deployment.md) first. Then follow [Quick Start With SeaTunnel Engine](../../getting-started/locally/quick-start-seatunnel-engine.md) to run this job.
> In batch mode, the connector uses each partition's latest offset, fetched when the split is assigned, as the stopping point. If `start_mode = timestamp` is set together with `start_mode.end_timestamp`, consumption stops at the offset of that timestamp instead.

```hocon
# Defining the runtime environment
env {
  parallelism = 2
  job.mode = "BATCH"
}
source {
  Kafka {
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
    format = text
    field_delimiter = "#"
    topic = "topic_1,topic_2,topic_3"
    bootstrap.servers = "localhost:9092"
    kafka.config = {
      client.id = client_1
      max.poll.records = 500
      auto.offset.reset = "earliest"
      enable.auto.commit = "false"
    }
  }  
}
sink {
  Console {}
}
```

### Regex Topic

```hocon
source {
    Kafka {
          topic = ".*seatunnel*."
          pattern = true
          bootstrap.servers = "localhost:9092"
          consumer.group = "seatunnel_group"
    }
}
```

### Dynamic Partition Discovery

For long-running streaming jobs, set `partition-discovery.interval-millis` to discover newly added partitions. New partitions start from `start_mode` unless the job already has checkpointed offsets for them.

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  Kafka {
    topic = "seatunnel_topic"
    bootstrap.servers = "localhost:9092"
    consumer.group = "seatunnel_group"
    start_mode = latest
    partition-discovery.interval-millis = 5000
    format = json
  }
}
```

### AWS MSK SASL/SCRAM

Replace the following `${username}` and `${password}` with the configuration values in AWS MSK.

```hocon
source {
    Kafka {
        topic = "seatunnel"
        bootstrap.servers = "xx.amazonaws.com.cn:9096,xxx.amazonaws.com.cn:9096,xxxx.amazonaws.com.cn:9096"
        consumer.group = "seatunnel_group"
        kafka.config = {
            security.protocol=SASL_SSL
            sasl.mechanism=SCRAM-SHA-512
            sasl.jaas.config="org.apache.kafka.common.security.scram.ScramLoginModule required username=\"username\" password=\"password\";"
            #security.protocol=SASL_SSL
            #sasl.mechanism=AWS_MSK_IAM
            #sasl.jaas.config="software.amazon.msk.auth.iam.IAMLoginModule required;"
            #sasl.client.callback.handler.class="software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        }
    }
}
```

### AWS MSK IAM

Download `aws-msk-iam-auth-1.1.5.jar` from https://github.com/aws/aws-msk-iam-auth/releases and put it in `$SEATUNNEL_HOME/plugin/kafka/lib` dir.

Please ensure the IAM policy have `"kafka-cluster:Connect",`. Like this:

```hocon
"Effect": "Allow",
"Action": [
    "kafka-cluster:Connect",
    "kafka-cluster:AlterCluster",
    "kafka-cluster:DescribeCluster"
],
```

Source Config

```hocon
source {
    Kafka {
        topic = "seatunnel"
        bootstrap.servers = "xx.amazonaws.com.cn:9098,xxx.amazonaws.com.cn:9098,xxxx.amazonaws.com.cn:9098"
        consumer.group = "seatunnel_group"
        kafka.config = {
            #security.protocol=SASL_SSL
            #sasl.mechanism=SCRAM-SHA-512
            #sasl.jaas.config="org.apache.kafka.common.security.scram.ScramLoginModule required username=\"username\" password=\"password\";"
            security.protocol=SASL_SSL
            sasl.mechanism=AWS_MSK_IAM
            sasl.jaas.config="software.amazon.msk.auth.iam.IAMLoginModule required;"
            sasl.client.callback.handler.class="software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        }
    }
}
```

### Kerberos Authentication Example

Please set JVM parameters `java.security.krb5.conf` before starting the SeaTunnel or update default `krb5.conf` in `/etc/krb5.conf`.

Source Config

```
source {
    Kafka {
        topic = "seatunnel"
        bootstrap.servers = "127.0.0.1:9092"
        consumer.group = "seatunnel_group"
        kafka.config = {
            security.protocol=SASL_PLAINTEXT
            sasl.kerberos.service.name=kafka
            sasl.mechanism=GSSAPI
            sasl.jaas.config="com.sun.security.auth.module.Krb5LoginModule required \n        useKeyTab=true \n        storeKey=true  \n        keyTab=\"/path/to/xxx.keytab\" \n        principal=\"user@xxx.com\";"
        }
    }
}
```

### Multiple Kafka Source

> This is written to the same pg table according to different formats and topics of parsing kafka Perform upsert operations based on the id

> Note: Kafka is an unstructured data source and should be use 'tables_configs', and 'table_list' will be removed in the future.

```hocon

env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Kafka {
    bootstrap.servers = "kafka_e2e:9092"
    tables_configs = [
      {
        topic = "^test-ogg-sou.*"
        pattern = true
        consumer.group = "ogg_multi_group"
        start_mode = earliest
        schema = {
          fields {
            id = "int"
            name = "string"
            description = "string"
            weight = "string"
          }
        },
        format = ogg_json
      },
      {
        topic = "test-cdc_mds"
        start_mode = earliest
        schema = {
          fields {
            id = "int"
            name = "string"
            description = "string"
            weight = "string"
          }
        },
        format = canal_json
      }
    ]
  }
}

sink {
  Jdbc {
    driver = org.postgresql.Driver
    url = "jdbc:postgresql://postgresql:5432/test?loggerLevel=OFF"
    user = test
    password = test
    generate_sink_sql = true
    database = test
    table = public.sink
    primary_keys = ["id"]
  }
}
```

```hocon

env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Kafka {
    bootstrap.servers = "kafka_e2e:9092"
    table_list = [
      {
        topic = "^test-ogg-sou.*"
        pattern = true
        consumer.group = "ogg_multi_group"
        start_mode = earliest
        schema = {
          fields {
            id = "int"
            name = "string"
            description = "string"
            weight = "string"
          }
        },
        format = ogg_json
      },
      {
        topic = "test-cdc_mds"
        start_mode = earliest
        schema = {
          fields {
            id = "int"
            name = "string"
            description = "string"
            weight = "string"
          }
        },
        format = canal_json
      }
    ]
  }
}

sink {
  Jdbc {
    driver = org.postgresql.Driver
    url = "jdbc:postgresql://postgresql:5432/test?loggerLevel=OFF"
    user = test
    password = test
    generate_sink_sql = true
    database = test
    table = public.sink
    primary_keys = ["id"]
  }
}
```

### Protobuf configuration

Set `format` to `protobuf`, configure `protobuf_message_name` and `protobuf_schema` parameters, and define the row structure with a `schema` block. Note: `format = protobuf` is only applied when `schema` is configured; otherwise the source falls back to the text deserializer and the protobuf options have no effect.

Example:

```hocon
source {
  Kafka {
    topic = "test_protobuf_topic_fake_source"
    format = protobuf
    protobuf_message_name = Person
    protobuf_schema = """
              syntax = "proto3";

              package org.apache.seatunnel.format.protobuf;

              option java_outer_classname = "ProtobufE2E";

              message Person {
                int32 c_int32 = 1;
                int64 c_int64 = 2;
                float c_float = 3;
                double c_double = 4;
                bool c_bool = 5;
                string c_string = 6;
                bytes c_bytes = 7;

                message Address {
                  string street = 1;
                  string city = 2;
                  string state = 3;
                  string zip = 4;
                }

                Address address = 8;

                map<string, float> attributes = 9;

                repeated string phone_numbers = 10;
              }
              """
    schema = {
        fields {
            c_int32 = int
            c_int64 = long
            c_float = float
            c_double = double
            c_bool = boolean
            c_string = string
            c_bytes = bytes
            Address {
                city = string
                state = string
                street = string
            }
            attributes = "map<string,float>"
            phone_numbers = "array<string>"
        }
    }
    bootstrap.servers = "kafkaCluster:9092"
    start_mode = "earliest"
    plugin_output = "kafka_table"
  }
}
```

### Protobuf with Schema Registry wire format

When consuming Protobuf messages that were encoded using Confluent Schema Registry, you need to set `strip_schema_registry_header` to `true`. The connector will automatically detect and remove the Schema Registry wire format header (magic byte, schema id, and message indexes) before deserializing the Protobuf message.

Example:

```hocon
source {
  Kafka {
    topic = "test_protobuf_schema_registry_topic"
    format = protobuf
    strip_schema_registry_header = true
    protobuf_message_name = Person
    protobuf_schema = """
              syntax = "proto3";

              package org.apache.seatunnel.format.protobuf;

              option java_outer_classname = "ProtobufE2E";

              message Person {
                int32 c_int32 = 1;
                int64 c_int64 = 2;
                float c_float = 3;
                double c_double = 4;
                bool c_bool = 5;
                string c_string = 6;
                bytes c_bytes = 7;

                message Address {
                  string street = 1;
                  string city = 2;
                  string state = 3;
                  string zip = 4;
                }

                Address address = 8;

                map<string, float> attributes = 9;

                repeated string phone_numbers = 10;
              }
              """
    schema = {
        fields {
            c_int32 = int
            c_int64 = long
            c_float = float
            c_double = double
            c_bool = boolean
            c_string = string
            c_bytes = bytes
            Address {
                city = string
                state = string
                street = string
            }
            attributes = "map<string,float>"
            phone_numbers = "array<string>"
        }
    }
    bootstrap.servers = "kafkaCluster:9092"
    start_mode = "earliest"
    plugin_output = "kafka_table"
  }
}
```

**Note**: When `strip_schema_registry_header` is enabled, the connector can safely handle both Schema Registry encoded messages and plain Protobuf messages. If the Schema Registry header is not detected, it will automatically fall back to standard Protobuf deserialization.

### Reading Kafka Headers

Use `kafka_headers_fields` to extract specific Kafka message headers as row fields. The header values are appended as STRING type fields after all regular schema fields.

> Note: Cannot be used with `NATIVE` format, which already exposes headers as a `Map<String, String>` field.

```hocon
source {
  Kafka {
    topic = "my-topic"
    bootstrap.servers = "localhost:9092"
    kafka_headers_fields = ["correlation-id", "x-trace-id"]
    schema = {
      fields {
        user_id = "int"
        name = "string"
      }
    }
    format = json
  }
}
```

The output row will contain: `user_id` (int), `name` (string), `correlation-id` (string), `x-trace-id` (string).  
If a header key is absent in a record, the corresponding field value will be `null`.

This is the counterpart of `kafka_headers_fields` in the Kafka sink connector, allowing round-trip header propagation between topics.

### Ignore No Leader Partition

When dealing with Kafka clusters that may have temporary leadership issues, you can configure the connector to ignore partitions without a leader:

```hocon
source {
  Kafka {
    topic = "test_topic"
    bootstrap.servers = "localhost:9092"
    consumer.group = "test_group"
    ignore_no_leader_partition = true
    partition-discovery.interval-millis = 10000
    start_mode = "earliest"
  }
}
```

With `ignore_no_leader_partition = true`, the connector will skip any partitions that don't have a leader during partition discovery, allowing the job to continue processing other healthy partitions. Note that `ignore_no_leader_partition = true` requires `partition-discovery.interval-millis` to be set to a positive value; otherwise the option rule rejects the job at submit time.

### format
If you need to retain Kafka's native information, you can refer to the following configuration.

Config Example:
```hocon
source {
  Kafka {
    topic = "test_topic_native_source"
    bootstrap.servers = "kafkaCluster:9092"
    start_mode = "earliest"
    format_error_handle_way = skip
    format = "NATIVE"
    consumer.group = "native_group"
  }
}
```

The returned data is as follows:
```json
{
  "headers": {
    "header1": "header1",
    "header2": "header2"
  },
  "key": "dGVzdF9ieXRlc19kYXRh",
  "offset": 42,
  "partition": 3,
  "timestamp": 1672531200000,
  "timestampType": "CREATE_TIME",
  "value": "dGVzdF9ieXRlc19kYXRh"
}
```
Note：key/value is of type byte[].

### Tombstone records

A tombstone is a Kafka record that has a key and no value, which compacted topics use to mark a
key as deleted. For the `json`, `text`, `canal_json`, `debezium_json`, `ogg_json`, `maxwell_json`,
`avro`, `compatible_kafka_connect_json` and `protobuf` formats the source reads a tombstone as a
record that produces no row: it is not a format error, so it is passed over whatever
`format_error_handle_way` is set to, and the offset moves on past it. The `text`, `canal_json`,
`debezium_json`, `ogg_json` and `avro` formats treat an empty (zero length) value the same way;
`json`, `maxwell_json` and `compatible_kafka_connect_json` pass over a null value only. For
`protobuf` an empty value is a valid message in which every field holds its default value, so it
is decoded into a row of defaults rather than passed over.

### Streaming With Dynamic Partition Discovery and EXACTLY_ONCE Sink

A common long-running pattern is to consume from Kafka with auto-offset commit, enable checkpointing, and pipe the records into a downstream sink. Enable dynamic partition discovery so newly created partitions are picked up without restarting the job, and configure the sink with `semantics = EXACTLY_ONCE` for end-to-end exactly-once delivery.

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  Kafka {
    topic = "orders"
    bootstrap.servers = "localhost:9092"
    consumer.group = "orders_consumer"
    start_mode = group_offsets
    commit_on_checkpoint = true
    partition-discovery.interval-millis = 30000
    format = json
    schema = {
      fields {
        order_id = bigint
        user_id = bigint
        amount = double
      }
    }
  }
}

sink {
  Kafka {
    topic = "orders_sink"
    bootstrap.servers = "localhost:9092"
    format = json
    semantics = EXACTLY_ONCE
    transaction_prefix = "orders_sink_job"
    partition_key_fields = ["order_id"]
  }
}
```

The same pattern works with `format = debezium_json` when you need to consume Debezium-formatted change events from a Kafka Connect sink and forward them downstream.

### Avro Deserialization

Use `format = avro` together with `avro_schema` when the Avro record layout (record name, namespace, or union structure) does not exactly match the SeaTunnel schema. When `avro_schema` is not provided, SeaTunnel derives the decode schema from the configured `schema` block and uses it as both reader and writer schema; set `avro_schema` explicitly whenever the producer's Avro layout (record name, namespace, union structure) differs from the SeaTunnel schema. There is no Confluent Schema Registry lookup or per-message schema fallback in the current implementation.

```hocon
source {
  Kafka {
    topic = "users_avro"
    bootstrap.servers = "localhost:9092"
    format = avro
    avro_schema = """
      {
        "type": "record",
        "name": "User",
        "namespace": "com.example",
        "fields": [
          {"name": "id", "type": "long"},
          {"name": "name", "type": "string"},
          {"name": "email", "type": ["null", "string"], "default": null}
        ]
      }
      """
    schema = {
      fields {
        id = bigint
        name = string
        email = string
      }
    }
  }
}
```

## FAQ

### What `start_mode` values are available and how do they differ?

| `start_mode` | Behavior |
|---|---|
| `earliest` | Consume from the earliest available offset in each partition |
| `latest` | Consume only new messages produced after the job starts |
| `group_offsets` | Resume from the committed offsets for the consumer group |
| `specific_offsets` | Start from explicitly specified offsets per partition |
| `timestamp` | Start from the first message at or after a given timestamp |

Use `group_offsets` to resume an interrupted job. Use `earliest` for a full replay from the beginning of the topic.

### How can I filter messages from the same topic by Kafka message key?

Use `format = "NATIVE"` to expose the raw Kafka metadata — including the `key` field — as part of each record. Then apply a SQL Transform to keep only messages matching the desired key value:

```hocon
source {
  Kafka {
    topic = "events"
    bootstrap.servers = "localhost:9092"
    format = "NATIVE"
    consumer.group = "my-group"
  }
}
transform {
  Sql {
    plugin_input = "kafka_source"
    plugin_output = "filtered"
    query = "SELECT * FROM kafka_source WHERE key = 'expected_key_base64'"
  }
}
```

Note: the `key` field in NATIVE format is base64-encoded bytes.

### What message formats does Kafka Source support?

Kafka Source supports: `json`, `text`, `canal_json`, `debezium_json`, `maxwell_json`, `ogg_json`, `avro`, `protobuf`, `compatible_kafka_connect_json`, and `NATIVE`. Use `NATIVE` when you need access to Kafka-level metadata (headers, key, partition, timestamp) as part of the record.

`format = avro` expects raw Avro-encoded messages by default. For messages produced by a Confluent `KafkaAvroSerializer`, set `strip_schema_registry_header = true` and provide `avro_schema`. SeaTunnel detects the header by its leading magic byte and strips the fixed five-byte wire header (magic byte `0` plus four-byte schema ID) before decoding, without contacting Schema Registry. The option is opt-in, so raw Avro behavior is unchanged when it is `false`.

### How do I configure SASL/Kerberos authentication?

The connector only forwards Kafka client properties that are placed inside the `kafka.config` block; top-level keys such as `kafka.security.protocol` are not recognized and are silently ignored. Put the authentication settings inside `kafka.config`:

```hocon
source {
  Kafka {
    bootstrap.servers = "broker:9092"
    topic = "secure-topic"
    consumer.group = "my-group"
    kafka.config = {
      security.protocol = "SASL_PLAINTEXT"
      sasl.mechanism = "GSSAPI"
      sasl.kerberos.service.name = "kafka"
      sasl.jaas.config = """com.sun.security.auth.module.Krb5LoginModule required
        useKeyTab=true
        keyTab="/etc/kafka/kafka.keytab"
        principal="user@REALM.COM";"""
    }
  }
}
```

### How are consumer group offsets committed?

Offsets are committed to Kafka when a SeaTunnel checkpoint completes. Ensure checkpointing is enabled via `checkpoint.interval` in the `env` block. If the job restarts with `start_mode = "group_offsets"`, it resumes from the last committed checkpoint offset.

## Changelog

<ChangeLog />
