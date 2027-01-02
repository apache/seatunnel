import ChangeLog from '../changelog/connector-elasticsearch.md';

# Elasticsearch

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Output data to Elasticsearch or OpenSearch-compatible clusters. The connector uses the Bulk API to buffer documents and flush them in batches. Document IDs are derived from the primary key columns, which makes the sink suitable for CDC workloads that need update and delete semantics. Elasticsearch `2.x` through `9.x` is supported.

## Key features

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

:::tip

Engine Supported

* supported  `ElasticSearch version is >= 2.x and <= 9.x`

:::

## Options

| name                    | type    | required |        default value         | description |
|-------------------------|---------|----------|------------------------------|-------------|
| hosts                   | array   | yes      | -                            | Cluster HTTP addresses in `host:port` form. Multiple hosts are allowed, e.g. `["host1:9200", "host2:9200"]`. |
| index                   | string  | yes      | -                            | Target index name. May contain field placeholders such as `seatunnel_${age}`; the referenced field must exist in the upstream row. Set `schema_save_mode = "IGNORE"` when using placeholder indices. |
| schema_save_mode        | string  | no       | CREATE_SCHEMA_WHEN_NOT_EXIST | How to handle the target index schema before writing: `RECREATE_SCHEMA`, `CREATE_SCHEMA_WHEN_NOT_EXIST`, `ERROR_WHEN_SCHEMA_NOT_EXIST`, `IGNORE`. |
| data_save_mode          | string  | no       | APPEND_DATA                  | How to handle existing documents before writing: `DROP_DATA`, `APPEND_DATA`, `ERROR_WHEN_DATA_EXISTS`. The Elasticsearch sink restricts this option to a `singleChoice` and explicitly excludes `CUSTOM_PROCESSING`. |
| index_type              | string  | no       | -                            | Deprecated. Maps to Elasticsearch `_type` for clusters that still require it. Leave unset for modern clusters. |
| primary_keys            | list    | no       | -                            | Primary key fields used to generate the document `_id`. Required for CDC sources that produce update / delete events. |
| key_delimiter           | string  | no       | `_`                          | Delimiter joining composite keys into `_id` (default `_`). Use a different character to avoid clashes with field values. |
| key_encoding            | enum    | no       | LEGACY                       | `LEGACY` keeps existing document IDs; `LENGTH_PREFIXED` avoids composite-key delimiter collisions. |
| auth_type               | enum    | no       | basic                        | Authentication mode: `basic` (HTTP Basic with `username`/`password`), `api_key` (separate API key id and secret) or `api_key_encoded` (Base64-encoded `id:secret`). |
| username                | string  | no       | -                            | Username for `basic` auth. |
| password                | string  | no       | -                            | Password for `basic` auth. |
| auth.api_key_id         | string  | no       | -                            | API key id for `api_key` auth. |
| auth.api_key            | string  | no       | -                            | API key secret for `api_key` auth. |
| auth.api_key_encoded    | string  | no       | -                            | Base64-encoded `id:secret` API key, alternative to `auth.api_key_id` + `auth.api_key`. |
| max_retry_count         | int     | no       | 3                            | Maximum retry attempts for a single bulk request. |
| max_batch_size          | int     | no       | 10                           | Maximum number of documents buffered in one bulk request before flushing. |
| tls_verify_certificate  | boolean | no       | true                         | Validate the server certificate when using HTTPS. |
| tls_verify_hostname    | boolean | no       | true                         | Validate the server hostname against the certificate. |
| tls_keystore_path       | string  | no       | -                            | Path to a PEM or JKS keystore for client-side mTLS. |
| tls_keystore_password   | string  | no       | -                            | Password for the keystore. |
| tls_truststore_path     | string  | no       | -                            | Path to a PEM or JKS truststore. |
| tls_truststore_password | string  | no       | -                            | Password for the truststore. |
| common-options          |         | no       | -                            | Sink plugin common parameters. See [Sink Common Options](../common-options/sink-common-options.md). |
| vectorization_fields    | array   | no       | -                            | Field names whose values should be stored as dense vectors. |
| vector_dimensions       | int     | no       | 0                            | Dimensionality of the dense vectors stored under `vectorization_fields`. Set together with `vectorization_fields`. |
| multi_table_sink_replica | int     | no       | 1                            | Number of sink writer replicas when writing multiple tables. Keep it at 1: the Elasticsearch writer does not declare a replica mode yet, so a value above 1 is rejected. See [Sink Common Options](../common-options/sink-common-options.md). |

### hosts [array]

`Elasticsearch` cluster http address, the format is `host:port` , allowing multiple hosts to be specified. Such as `["host1:9200", "host2:9200"]`.

### index [string]

`Elasticsearch`  `index` name.Index support contains variables of field name,such as `seatunnel_${age}`(Need to configure schema_save_mode="IGNORE"),and the field must appear at seatunnel row.
If not, we will treat it as a normal index.

### index_type [string]

`Elasticsearch` index type, it is recommended not to specify in elasticsearch 6 and above

### primary_keys [list]

Primary key fields used to generate the document `_id`, this is cdc required options.

### key_delimiter [string]

Delimiter for composite keys ("_" by default), e.g., "$" would result in document `_id` "KEY1$KEY2$KEY3".

### key_encoding [enum]

`LEGACY` (default) keeps existing document IDs. With multiple `primary_keys`, values containing `key_delimiter` can produce the same ID. Set `LENGTH_PREFIXED` to encode each formatted value as `<length>:<value>`; for example, `["1_1", "2"]` becomes `3:1_11:2` and `["1", "1_2"]` becomes `1:13:1_2`. This mode ignores `key_delimiter` and leaves single-key IDs unchanged.

Changing this option for an existing composite-key index changes its document IDs. Reindex or migrate existing documents before switching; otherwise subsequent writes can create duplicates instead of updating the old IDs.

### multi_table_sink_replica [int]

The replica number of sink writers used for each table in a multi-table sink job. Keep it at 1: the Elasticsearch writer does not declare a replica mode yet, so a value above 1 is rejected. See [Sink Common Options](../common-options/sink-common-options.md).

## Authentication

The Elasticsearch connector supports multiple authentication methods to connect to secured Elasticsearch clusters. You can choose the appropriate authentication method based on your Elasticsearch security configuration.

### auth_type [enum]

Specifies the authentication method to use. Supported values:
- `basic` (default): HTTP Basic Authentication using username and password
- `api_key`: Elasticsearch API Key authentication using separate ID and key
- `api_key_encoded`: Elasticsearch API Key authentication using encoded key

If not specified, defaults to `basic` for backward compatibility.

### Basic Authentication

Basic authentication uses HTTP Basic Authentication with username and password credentials.

#### username [string]

Username for basic authentication (x-pack username).

#### password [string]

Password for basic authentication (x-pack password).

### vectorization_fields [array]
Field names that require vector conversion, supported by Elasticsearch 7.3 and later versions

### vector_dimensions [int]
Vector dimension, supported by Elasticsearch 7.3 and later versions

**Example:**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "basic"
        username = "elastic"
        password = "your_password"
        index = "my_index"
    }
}
```

### API Key Authentication

API Key authentication provides a more secure way to authenticate with Elasticsearch using API keys.

#### auth.api_key_id [string]

The API key ID generated by Elasticsearch.

#### auth.api_key [string]

The API key secret generated by Elasticsearch.

#### auth.api_key_encoded [string]

Base64 encoded API key in the format `base64(id:api_key)`. This is an alternative to specifying `auth.api_key_id` and `auth.api_key` separately.

**Note:** You can use either `auth.api_key_id` + `auth.api_key` OR `auth.api_key_encoded`, but not both.

**Example with separate ID and key:**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "api_key"
        auth.api_key_id = "your_api_key_id"
        auth.api_key = "your_api_key_secret"
        index = "my_index"
    }
}
```

**Example with encoded key:**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "api_key_encoded"
        auth.api_key_encoded = "eW91cl9hcGlfa2V5X2lkOnlvdXJfYXBpX2tleV9zZWNyZXQ="
        index = "my_index"
    }
}
```



### max_retry_count [int]

one bulk request max try size

The sink retains the top-level Bulk response status and individual error details. It omits metadata for successful individual operations because those fields are unused during ingestion.

### max_batch_size [int]

The maximum number of documents buffered by each sink writer before sending a Bulk API request. The default is `10`. This limit counts documents, not bytes.

For batch imports, set this option explicitly and benchmark increasing batch sizes with representative data. Keep parallelism and index settings fixed when comparing results. For example:

```hocon
sink {
  Elasticsearch {
    hosts = ["http://localhost:9200"]
    index = "batch-import"
    max_batch_size = 1000
  }
}
```

`1000` is a starting point for measurement, not a universally optimal size. Larger batches reduce per-request overhead but increase buffered memory and the time low-volume input waits for a full batch. Account for document size and concurrent table writers; a document-count limit does not bound the HTTP payload size. See Elasticsearch's [indexing-speed guidance](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed) for bulk sizing.

Batch jobs flush pending documents at completion. For low-volume streaming jobs on Zeta, see [Timer flush on Zeta](#timer-flush-on-zeta) to configure `sink.flush.interval` independently of the batch-size threshold.

### tls_verify_certificate [boolean]

Enable certificates validation for HTTPS endpoints

### tls_verify_hostname [boolean]

Enable hostname validation for HTTPS endpoints

### tls_keystore_path [string]

The path to the PEM or JKS key store. This file must be readable by the operating system user running SeaTunnel.

### tls_keystore_password [string]

The key password for the key store specified

### tls_truststore_path [string]

The path to PEM or JKS trust store. This file must be readable by the operating system user running SeaTunnel.

### tls_truststore_password [string]

The key password for the trust store specified

### common options

Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details

### schema_save_mode

Before the synchronous task is turned on, different treatment schemes are selected for the existing surface structure of the target side.
Option introduction：  
`RECREATE_SCHEMA` ：Will create when the table does not exist, delete and rebuild when the table is saved  
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：Will Created when the table does not exist, skipped when the table is saved  
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：Error will be reported when the table does not exist  
`IGNORE` ：Ignore the treatment of the table

### data_save_mode

Before the synchronous task is turned on, different processing schemes are selected for data existing data on the target side.
Option introduction：  
`DROP_DATA`： Preserve database structure and delete data  
`APPEND_DATA`：Preserve database structure, preserve data  
`ERROR_WHEN_DATA_EXISTS`：When there is data, an error is reported

### Timer flush on Zeta

This engine-level feature is supported only by Zeta. Spark and Flink do not inject `FlushSignal` records. On Zeta, configure `sink.flush.interval` in the `env` block to flush pending bulk requests before `max_batch_size` is reached.

:::tip

Elasticsearch timer flush does not provide 2PC exactly-once semantics. The Elasticsearch Sink currently provides at-least-once delivery, and retries can produce duplicate writes when document IDs are not deterministic.

:::

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  Elasticsearch {
    hosts = ["localhost:9200"]
    index = "seatunnel-index"
    max_batch_size = 10000
  }
}
```

## Examples

Simple

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "seatunnel-${age}"
        schema_save_mode="IGNORE"
    }
}

```
Multi-table writing

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        multi_table_sink_replica = 1
    }
}
```

vector-field writing

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        vectorization_fields = ["review_embedding"]  
        vector_dimensions = 1024 
    }
}
```

CDC(Change data capture) event

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "seatunnel-${age}"
        schema_save_mode="IGNORE"
        # cdc required options
        primary_keys = ["key1", "key2", ...]
    }
}

```
CDC(Change data capture) event Multi-table writing

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        primary_keys = ["${primary_key}"]
    }
}
```

SSL (Disable certificates validation)

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_verify_certificate = false
    }
}
```

SSL (Disable hostname validation)

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_verify_hostname = false
    }
}
```

SSL (Enable certificates validation)

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_keystore_path = "${your elasticsearch home}/config/certs/http.p12"
        tls_keystore_password = "${your password}"
    }
}
```

SAVE_MODE

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
        data_save_mode = "APPEND_DATA"
    }
}
```

### Schema Evolution

CDC collection supports a limited number of schema changes. The currently supported schema changes include:

* Adding columns.

Example:

```hocon
env {
  # You can set engine configuration here
  parallelism = 5
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  read_limit.bytes_per_second = 7000000
  read_limit.rows_per_second = 400
}

source {
  MySQL-CDC {
    server-id = 5652-5657
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"
    schema-changes.enabled = true
  }
}

sink {
  Elasticsearch {
    hosts = ["https://elasticsearch:9200"]
    username = "elastic"
    password = "elasticsearch"
    tls_verify_certificate = false
    tls_verify_hostname = false
    index = "schema_change_index"
    index_type = "_doc"
    "schema_save_mode" = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    "data_save_mode" = "APPEND_DATA"
  }
}
```

## Changelog

<ChangeLog />
