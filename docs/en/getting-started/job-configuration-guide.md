---
sidebar_position: 2
---

# Job Configuration Guide

SeaTunnel jobs are defined declaratively. Instead of writing code for most integrations, you describe the execution environment, the source side, optional transforms, and the sink side in a configuration file.

This guide explains the structure of a SeaTunnel job, how data flows between plugins, and how to move from the built-in sample to a real pipeline.

## Configuration Anatomy

Most SeaTunnel jobs follow the same top-level structure:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

transform {
  FieldMapper {
    plugin_input = "fake"
    plugin_output = "renamed"
    field_mapper = {
      name = user_name
      age = age
    }
  }
}

sink {
  Console {
    plugin_input = "renamed"
  }
}
```

At a high level:

- `env` controls how the job executes
- `source` defines where data comes from
- `transform` changes data in-flight
- `sink` defines where data goes

## The `env` Block

The `env` block contains execution-level settings. Some keys are common across engines, while others are engine-specific.

Common settings usually include:

| Key | Meaning |
| --- | --- |
| `job.mode` | `BATCH` or `STREAMING` |
| `parallelism` | Default parallelism for the job |
| `job.name` | Optional display name for the job |
| `checkpoint.interval` | Checkpoint interval for streaming jobs and exactly-once workflows |

If you use Flink or Spark, engine-specific settings are also configured in `env`. See [JobEnvConfig](../introduction/configuration/JobEnvConfig.md) for the detailed engine parameter rules.

## The `source` Block

The `source` block describes how SeaTunnel reads data from an external system.

A source usually includes:

- connector name
- connection parameters
- read scope, such as table, topic, path, or query
- schema or format-related parameters
- `plugin_output` so downstream plugins can refer to this output explicitly

If you use multiple sources in one job, naming each source output clearly will make the pipeline easier to read and maintain.

## The `transform` Block

The `transform` block is optional. Use it when the data needs to be filtered, renamed, enriched, mapped, or validated before it reaches the sink.

Typical use cases:

- rename or map fields
- filter rows
- convert row kinds
- run SQL transforms
- validate data before writing

SeaTunnel supports going directly from `source` to `sink`. If no transform is needed, you can omit this block completely.

## The `sink` Block

The `sink` block defines how SeaTunnel writes data to the target system.

A sink usually includes:

- connector name
- connection parameters
- target table, topic, or path
- write semantics or batching parameters
- `plugin_input` pointing to the upstream source or transform output

Different sinks expose different options. Use the relevant connector document for exact option names, defaults, and examples.

## `plugin_input` And `plugin_output`

These two keys are the most important conventions for understanding how data moves through a SeaTunnel job.

- `plugin_output` names the data stream produced by a source or transform
- `plugin_input` tells a transform or sink which upstream stream to consume

This is especially useful when:

- one job reads from multiple sources
- one transform fans out into multiple sinks
- different branches of a job should remain easy to understand

If a job has only one upstream path, SeaTunnel can often follow the default convention without requiring both fields. Explicit naming is still recommended for readability.

### Route two sources to two sinks

This Apache SeaTunnel 3.1.0 Zeta example gives each source a distinct output name. Each sink
subscribes to one name, so the two datasets follow independent paths in the same batch job.

```text
Orders FakeSource     -- orders_rows --> LocalFile /orders
Customers FakeSource  -- customers_rows --> LocalFile /customers
```

Install `connector-fake` and `connector-file-local` using the
[connector installation instructions](./locally/deployment.md#download-the-connector-plugins).
Save the following as `config/route-orders-and-customers.conf`.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "orders_rows"
    row.num = 2
    schema {
      fields {
        order_id = int
      }
    }
    rows = [
      { kind = INSERT, fields = [101] },
      { kind = INSERT, fields = [102] }
    ]
  }
  FakeSource {
    plugin_output = "customers_rows"
    row.num = 1
    schema {
      fields {
        customer_id = int
      }
    }
    rows = [
      { kind = INSERT, fields = [201] }
    ]
  }
}

sink {
  LocalFile {
    plugin_input = ["orders_rows"]
    path = "${route_dir}/orders"
    tmp_path = "${route_dir}/tmp-orders"
    file_format_type = "json"
  }
  LocalFile {
    plugin_input = ["customers_rows"]
    path = "${route_dir}/customers"
    tmp_path = "${route_dir}/tmp-customers"
    file_format_type = "json"
  }
}
```

From the SeaTunnel installation directory, run the job with a fresh output directory and inspect
both targets.

```bash
route_dir=$(mktemp -d "${TMPDIR:-/tmp}/seatunnel-routing.XXXXXX")
./bin/seatunnel.sh --config ./config/route-orders-and-customers.conf -m local -i "route_dir=$route_dir"
find "$route_dir/orders" -type f -name '*.json' -exec cat {} +
find "$route_dir/customers" -type f -name '*.json' -exec cat {} +
```

| Target | Expected JSON records |
| --- | --- |
| `orders` | `{"order_id":101}` and `{"order_id":102}` |
| `customers` | `{"customer_id":201}` |

The [Sink Common Options](../connectors/common-options/sink-common-options.md) reference
explains list syntax and how multiple input names combine rows into one sink. For a job running
on 2.3.13, follow its [versioned Sink Common Options](https://seatunnel.apache.org/docs/2.3.13/connectors/common-options/sink-common-options/),
which illustrates a single input with a string. For row matching by key, see the
[multi-table and cross-source join limitations](../transforms/multi-table-transform-and-join-boundary.md).

## Supported Configuration Formats

SeaTunnel supports three formats out of the box, selected by the config file extension:

- **HOCON** (`.conf`, and the fallback for any unknown extension): the default and most commonly
  used format
- **JSON** (`.json`): useful when configuration is generated by another system
- **SQL** (`.sql`): useful when expressing jobs in SQL-oriented workflows

The submit command is the same for all of them:

```shell
bin/seatunnel.sh --config job.conf -m local
bin/seatunnel.sh --config job.json -m local
bin/seatunnel.sh --config job.sql -m local
```

The selection is implemented through the `ConfigAdapter` SPI, so other formats can be added without
changing SeaTunnel. See
[Supported Formats And Custom Adapters](../introduction/concepts/config.md#supported-formats-and-custom-adapters)
for the contract and an example adapter.

Use these references for format-specific details:

- [Config Concept](../introduction/concepts/config.md)
- [SQL configuration](../introduction/configuration/sql-config.md)

## Moving From The Sample To A Real Job

The fastest way to build a real job is to replace the sample plugins gradually:

1. Keep the `env` block from the sample.
2. Replace `FakeSource` with a real source connector.
3. Replace `Console` with the target sink connector.
4. Add transforms only when the source schema and target schema do not align directly.
5. Add connector-specific jars or drivers if required.

For example:

- MySQL to Doris
- Kafka to Iceberg
- S3File to StarRocks
- PostgreSQL CDC to Kafka

## Validation Checklist

Before running a job, verify these points:

- Java and `JAVA_HOME` are set correctly
- required connector plugins are installed
- third-party drivers are present if required
- source credentials and network access are valid
- target table, topic, or path already exists when required
- `job.mode` matches the connector capabilities you intend to use

## Next Steps

- Need a runnable first example: [Quick Start With SeaTunnel Engine](./locally/quick-start-seatunnel-engine.md)
- Need end-to-end examples built from real connectors: [Scenario Recipes](./recipes/overview.md)
- Need connector parameters: [Source Connectors](../connectors/source-overview.md) and [Sink Connectors](../connectors/sink-overview.md)
- Need transform capabilities: [Transforms](../transforms/overview.md)
- Need engine-level details: [Engine Overview](../engines/overview.md)
