import ChangeLog from '../changelog/connector-nebulagraph.md';

# NebulaGraph

> NebulaGraph sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

The NebulaGraph sink writes SeaTunnel rows to one existing vertex tag or edge type. It uses parameterized DML, available in NebulaGraph 3.5 and later.

Create the target space and tag or edge type before the job starts.

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [ ] [support multiple table write](../../introduction/concepts/connector-v2-features.md)

## Options

| name | type | required | default value | description |
|------|------|----------|---------------|-------------|
| hosts | list | yes | - | NebulaGraph graphd addresses in `host:port` form. Bracketed IPv6 addresses are also supported. |
| username | string | yes | - | NebulaGraph username. |
| password | string | yes | - | NebulaGraph password. |
| space | string | yes | - | Existing NebulaGraph space. |
| tag | string | for vertices | - | Existing vertex tag. Set either `tag` or `edge_type`. |
| vid_field | string | for vertices | - | Input field used as the vertex ID. |
| edge_type | string | for edges | - | Existing edge type. Requires a `BATCH` job. |
| src_vid_field | string | for edges | - | Input field used as the source vertex ID. |
| dst_vid_field | string | for edges | - | Input field used as the destination vertex ID. |
| rank_field | string | no | - | For edges, the input field used as the rank. If omitted, the rank is `0`. |
| write_fields | list | no | all fields except the configured IDs and rank | Input fields written as tag or edge properties. |
| write_mode | enum | no | `INSERT` | Vertices support `INSERT` and `UPDATE`. Edges support `INSERT`. |
| batch_size | int | no | 500 | Number of rows in each nGQL request. |
| timeout_millis | int | no | 30000 | Connection, socket, and session wait timeout in milliseconds. |
| max_retries | int | no | 0 | Retries after the initial write attempt. |
| retry_interval_millis | int | no | 1000 | Delay between retries in milliseconds. |
| common-options | | no | - | Sink common options. |

### write_mode [enum]

- For vertices, `INSERT` accepts only `INSERT` rows and sends `INSERT VERTEX IF NOT EXISTS`. A replay does not overwrite an existing vertex.
- For edges, `INSERT` accepts only `INSERT` rows and sends `INSERT EDGE`. Writing the same source ID, destination ID, edge type, and rank again replaces that edge's properties. Reversed endpoints or a different rank identify separate edges.
- `UPDATE` accepts `INSERT` and `UPDATE_AFTER` rows, ignores `UPDATE_BEFORE`, and sends `UPDATE VERTEX`. The vertex must already exist.

`DELETE` rows are rejected in both modes.

### common options

Sink plugin common parameters, see [Sink Common Options](../common-options/sink-common-options.md) for details.

## Supported Types

Vertex IDs and edge endpoints may be `STRING`, `TINYINT`, `SMALLINT`, `INT`, or `BIGINT` and must match the space's vertex ID type. An edge rank may be `TINYINT`, `SMALLINT`, `INT`, or `BIGINT`. Configured ID and rank fields must be non-null. NebulaGraph's rank parser rejects the minimum `BIGINT` value, `-9223372036854775808`.

| SeaTunnel property type | NebulaGraph parameter value |
|-------------------------|-----------------------------|
| STRING | string |
| BOOLEAN | boolean |
| BYTES | binary |
| TINYINT / SMALLINT / INT / BIGINT | integer |
| FLOAT / DOUBLE | floating point |
| DATE | date |
| TIME | time |
| TIMESTAMP | datetime |

Other property types are rejected during sink initialization.

## Write Guarantees and Limits

- The sink provides at-least-once delivery. It flushes on `batch_size`, checkpoint preparation, and writer close.
- `max_retries` defaults to `0` because retrying a request after an ambiguous network failure can repeat a write. Enable retries only when the selected write mode is safe for the job.
- Each sink block writes to one tag or edge type. Use separate sink blocks for multiple targets.
- Space, tag, edge type, and property names must use letters, digits, or underscores and must not start with a digit.
- The connector uses the default NebulaGraph Thrift socket transport. TLS and HTTP/2 transport options are not exposed in this version.

## Task Example

Create the space and tag before running the job, for example:

```ngql
CREATE SPACE IF NOT EXISTS examples(vid_type = FIXED_STRING(64));
USE examples;
CREATE TAG IF NOT EXISTS person(name string, age int);
```

After the schema is available on graphd, the following job writes two vertices:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 2
    schema = {
      fields {
        id = string
        name = string
        age = int
      }
    }
  }
}

sink {
  NebulaGraph {
    hosts = ["localhost:9669"]
    username = "root"
    password = "nebula"
    space = "examples"
    tag = "person"
    vid_field = "id"
    write_fields = ["name", "age"]
    write_mode = "INSERT"
  }
}
```

To write edges in the same space, run `CREATE EDGE IF NOT EXISTS follows(strength int);` after `USE examples;`. Keep the job in `BATCH` mode and use a source with `source_id`, `destination_id`, `edge_rank`, and `strength` fields.

```hocon
sink {
  NebulaGraph {
    hosts = ["localhost:9669"]
    username = "root"
    password = "nebula"
    space = "examples"
    edge_type = "follows"
    src_vid_field = "source_id"
    dst_vid_field = "destination_id"
    rank_field = "edge_rank"
    write_fields = ["strength"]
  }
}
```

## Changelog

<ChangeLog />
