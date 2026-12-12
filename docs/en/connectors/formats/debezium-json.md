# Debezium Format

Changelog-Data-Capture Format: Serialization Schema Format: Deserialization Schema

Debezium is a set of distributed services to capture changes in your databases so that your applications can see those changes and respond to them. Debezium records all row-level changes within each database table in a *change event stream*, and applications simply read these streams to see the change events in the same order in which they occurred.

Seatunnel supports to interpret Debezium JSON messages as INSERT/UPDATE/DELETE messages into seatunnel system. This is useful in many cases to leverage this feature, such as

        synchronizing incremental data from databases to other systems
        auditing logs
        real-time materialized views on databases
        temporal join changing history of a database table and so on.

Seatunnel also supports to encode the INSERT/UPDATE/DELETE messages in Seatunnel asDebezium JSON messages, and emit to storage like Kafka.

## Limitations

UPDATE messages must contain a complete row image; partial updates containing only changed fields are not supported.

# Format Options

|              Option               | Default | Required |                                             Description                                              |
|-----------------------------------|---------|----------|------------------------------------------------------------------------------------------------------|
| format                            | json    | yes      | Specify what format to use, here should be 'debezium_json'.                                          |
| debezium_record_include_schema    | true    | no       | Kafka and Amazon SQS source option. Whether the Debezium JSON record carries a schema envelope. Set to `false` when consuming schema-less Debezium JSON. |
| debezium_record_table_filter      | (none)  | no       | Kafka source option. Filter the Debezium records by table identifier.                                 |
| debezium_decimal_handling_mode    | precise | no       | Kafka and Amazon SQS source option. How the Debezium connector encoded `DECIMAL` columns: `precise`, `double` or `string`. See [Decimal handling](#decimal-handling). |

> **Note:** The prefixed key `debezium-json.ignore-parse-errors` is not a valid configuration key and has no effect. Whether unparseable records are skipped is decided by each connector (for example, the Kafka source always skips them for Debezium JSON).

:::warning

In the current SeaTunnel implementation, `debezium-json.ignore-parse-errors` is not read from the job
configuration. The Kafka source always skips rows with parse errors in `debezium_json` format, while
the Amazon SQS source fails on them. Whether Debezium records include the schema is controlled by
connector-specific options such as the Kafka source's `debezium_record_include_schema`, not by a
`debezium-json.*` option.

:::

## Decimal handling

Debezium encodes `DECIMAL` and `NUMERIC` columns according to its `decimal.handling.mode`. Set
`debezium_decimal_handling_mode` on the source to the same value:

| Debezium `decimal.handling.mode` | JSON value                                    | `debezium_decimal_handling_mode` |
|----------------------------------|-----------------------------------------------|----------------------------------|
| `precise` (default)              | base64 unscaled bytes, for example `"MDk="`   | `precise` (default)              |
| `double`                         | number, for example `123.45`                  | `double`                         |
| `string`                         | decimal literal, for example `"123.45"`       | `string`                         |

A digits-only literal such as `"1234"` is also valid base64, so the reader cannot tell the two
encodings apart on its own: with `precise` it is decoded as bytes, with `string` it is read as the
number 1234. With `precise`, a text that is not valid base64 is a parse error.

# How To Use

## Kafka Uses example

Debezium provides a unified format for changelog, here is a simple example for an update operation captured from a MySQL products table:

```bash
{
	"before": {
		"id": 111,
		"name": "scooter",
		"description": "Big 2-wheel scooter ",
		"weight": 5.18
	},
	"after": {
		"id": 111,
		"name": "scooter",
		"description": "Big 2-wheel scooter ",
		"weight": 5.17
	},
	"source": {
		"version": "1.1.1.Final",
		"connector": "mysql",
		"name": "dbserver1",
		"ts_ms": 1589362330000,
		"snapshot": "false",
		"db": "inventory",
		"table": "products",
		"server_id": 223344,
		"gtid": null,
		"file": "mysql-bin.000003",
		"pos": 2090,
		"row": 0,
		"thread": 2,
		"query": null
	},
	"op": "u",
	"ts_ms": 1589362330904,
	"transaction": null
}
```

Note: please refer to [Debezium documentation](https://github.com/debezium/debezium/blob/v1.9.8.Final/documentation/modules/ROOT/pages/connectors/mysql.adoc#data-change-events) about the meaning of each fields.

The MySQL products table has 4 columns (id, name, description and weight).
The above JSON message is an update change event on the products table where the weight value of the row with id = 111 is changed from 5.18 to 5.17.
Assuming the messages have been synchronized to Kafka topic products_binlog, then we can use the following Seatunnel conf to consume this topic and interpret the change events by Debezium format.

**In this config, you must specify the `schema` and `debezium_record_include_schema` options **
- `schema` should same with your table format
- if your json data contains `schema` field, `debezium_record_include_schema` should be true, and if your json data doesn't contains `schema` field, `debezium_record_include_schema` should be false
- `{"schema" : {}, "payload": { "before" : {}, "after": {} ... } }` --> `true`
- `{"before" : {}, "after": {} ... }` --> `false`

```bash
env {
    parallelism = 1
    job.mode = "BATCH"
}

source {
  Kafka {
    bootstrap.servers = "kafkaCluster:9092"
    topic = "products_binlog"
    plugin_output = "kafka_name"
    start_mode = earliest
    schema = {
      fields {
           id = "int"
           name = "string"
           description = "string"
           weight = "string"
      }
    }
    debezium_record_include_schema = false
    format = debezium_json
  }

}

transform {
}

sink {
  Kafka {
    bootstrap.servers = "kafkaCluster:9092"
    topic = "consume-binlog"
    format = debezium_json
  }
}
```

# See Also

SeaTunnel supports several other CDC changelog formats with the same INSERT/UPDATE/DELETE interpretation:

- [Canal JSON](canal-json.md)
- [Maxwell JSON](maxwell-json.md)
- [OGG JSON](ogg-json.md)

