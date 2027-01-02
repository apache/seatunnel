# Intro To Config File

If you are writing your first real SeaTunnel job, this page is the fastest way to understand the four blocks that appear in almost every config: `env`, `source`, `transform`, and `sink`.

SeaTunnel supports `hocon`, `json`, and `SQL` config formats. HOCON is the most common format in quick starts and production examples. For SQL format, see [SQL configuration](../configuration/sql-config.md).

If you want the shortest first-run path before reading this page, start with [Getting Started Overview](../../getting-started/overview.md) and [Quick Start With SeaTunnel Engine](../../getting-started/locally/quick-start-seatunnel-engine.md).

## Example

Before you read on, you can find example configs [here](https://github.com/apache/seatunnel/tree/dev/seatunnel-e2e/seatunnel-connector-v2-e2e/connector-jdbc-e2e/connector-jdbc-e2e-part-1/src/test/resources) and in the binary package's `config` directory.

## Config File Structure

The config file is similar to the below one:

:::caution warn

The old configuration name `source_table_name`/`result_table_name` is deprecated, please migrate to the new name `plugin_input`/`plugin_output` as soon as possible.

:::

### hocon

```hocon
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    row.num = 100
    schema = {
      fields {
        name = "string"
        age = "int"
        card = "int"
      }
    }
  }
}

transform {
  Filter {
    plugin_input = "fake"
    plugin_output = "fake1"
    fields = [name, card]
  }
}

sink {
  Clickhouse {
    host = "clickhouse:8123"
    database = "default"
    table = "seatunnel_console"
    fields = ["name", "card"]
    username = "default"
    password = ""
    plugin_input = "fake1"
  }
}
```

Most SeaTunnel jobs follow this structure: `env`, `source`, `transform`, and `sink`. Once you understand these four sections, it becomes much easier to read quick starts and connector examples.

### env

Use `env` for job-level and engine-level settings such as `job.mode`, `parallelism`, checkpoint options, and engine-specific parameters.

Common parameters are shared across engines. Engine-specific parameters are separated by prefix. For Flink and Spark, see [JobEnvConfig](../configuration/JobEnvConfig.md).

The most common `env` parameters are:

- `job.mode`: chooses `BATCH` or `STREAMING`
- `job.name`: sets the job name shown by the engine and UI
- `parallelism`: controls how many parallel readers and writers SeaTunnel uses
- `checkpoint.interval`: enables periodic checkpoints in streaming jobs
- `checkpoint.timeout`: limits how long a checkpoint can run before the job fails
- `jars`: loads extra third-party JARs needed by the job
- `shade.identifier`: selects the config encryption or decryption strategy

For the full parameter list, engine-specific prefixes, and more examples, see [JobEnvConfig](../configuration/JobEnvConfig.md).

### source

`source` defines where SeaTunnel reads data from. You can declare multiple sources in one job. Each connector has its own parameters, plus common wiring fields such as `plugin_output`, which names the dataset produced by that source.

See the full list in [Source Connectors](../../connectors/source-overview.md).

### transform

`transform` is optional. Use it when you need field mapping, filtering, type conversion, SQL processing, or other intermediate shaping between source and sink. If you do not need that layer, a job can go directly from source to sink, like this:

```hocon
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    row.num = 100
    schema = {
      fields {
        name = "string"
        age = "int"
        card = "int"
      }
    }
  }
}

sink {
  Clickhouse {
    host = "clickhouse:8123"
    database = "default"
    table = "seatunnel_console"
    fields = ["name", "age", "card"]
    username = "default"
    password = ""
    plugin_input = "fake"
  }
}
```

Like source connectors, each transform has its own parameters. See [Transforms](../../transforms/overview.md).

### sink

`sink` defines where the processed data is written. Sink connectors are similar to source connectors, but they focus on write behavior, destination schema, commit mode, and delivery guarantees.

See [Supported Sinks](../../connectors/sink-overview.md).

### How `plugin_output` And `plugin_input` Work

When a job contains multiple sources, transforms, or sinks, SeaTunnel needs a way to describe which dataset flows into which next step. That wiring is done by `plugin_output` and `plugin_input`.

- `plugin_output` names the dataset produced by the current source or transform
- `plugin_input` tells a transform or sink which upstream dataset to consume

In simple one-source jobs, you can often omit them because SeaTunnel uses a default convention and passes the previous module's output forward automatically.

### Config Keys And Path Expressions

SeaTunnel's config path separator is `->`, so `a->b = 1` defines the nested `a.b`, while the dot in `job.mode` is part of the key name; every config file load runs keys through that path parser, including configs read by a config adapter and the internal re-parse that serves `-i` variable substitution even when no `-i` value is passed. A key that is a valid path expression is still parsed as a path (quotes are dropped and surrounding unquoted whitespace is trimmed), so a quoted `"a->b" = 1` is stored as the nested `a.b`; a key the parser rejects stays a single literal key instead of failing the load, for example the regex field name `^t_nova_.*$` or a key containing `$`, `:` or `${...}`. HOCON also treats some of those characters as syntax, so quote such keys in the file itself: write `"$systemId" = "string"`, not `$systemId = "string"`. REST submissions follow the same rules, see [REST API V2](../../engines/zeta/rest-api-v2.md).

## Multi-line Support

In `hocon`, multiline strings are supported, which allows you to include extended passages of text without worrying about newline characters or special formatting. This is achieved by enclosing the text within triple quotes **`"""`** . For example:

```
var = """
Apache SeaTunnel is a
next-generation high-performance,
distributed, massive data integration tool.
"""
sql = """ select * from "table" """
```

## Json Format Support

Before writing the config file, please make sure that the name of the config file should end with `.json`.

```json

{
  "env": {
    "job.mode": "batch"
  },
  "source": [
    {
      "plugin_name": "FakeSource",
      "plugin_output": "fake",
      "row.num": 100,
      "schema": {
        "fields": {
          "name": "string",
          "age": "int",
          "card": "int"
        }
      }
    }
  ],
  "transform": [
    {
      "plugin_name": "Filter",
      "plugin_input": "fake",
      "plugin_output": "fake1",
      "fields": ["name", "card"]
    }
  ],
  "sink": [
    {
      "plugin_name": "Clickhouse",
      "host": "clickhouse:8123",
      "database": "default",
      "table": "seatunnel_console",
      "fields": ["name", "card"],
      "username": "default",
      "password": "",
      "plugin_input": "fake1"
    }
  ]
}

```

## Supported Formats And Custom Adapters

SeaTunnel selects the parser from the config file extension:

| Extension | Format | Provided by |
|---|---|---|
| `.conf`, or any extension that is not listed below | HOCON | built in, the default format |
| `.json` | JSON | built in, parsed in JSON mode |
| `.sql` | SQL | the `seatunnel-config-sql` adapter |

All of them are submitted with the same command:

```shell
bin/seatunnel.sh --config job.conf -e local
bin/seatunnel.sh --config job.json -e local
bin/seatunnel.sh --config job.sql -e local
```

The lookup is implemented by the `ConfigAdapter` SPI, so a new format does not require a change in
SeaTunnel itself: you can ship an adapter for it.

### Writing Your Own Adapter

1. Implement `org.apache.seatunnel.api.configuration.ConfigAdapter`:

```java
public class YamlConfigAdapter implements ConfigAdapter {

    @Override
    public String[] extensionIdentifiers() {
        return new String[] {"yaml", "yml"};
    }

    @Override
    public Map<String, Object> loadConfig(Path configFilePath) {
        // Parse the file and return a nested map that mirrors the document.
    }
}
```

2. Register the implementation for `ServiceLoader`. The adapters shipped with SeaTunnel use
   `@AutoService(ConfigAdapter.class)`; without that annotation, add the fully qualified class name
   to `META-INF/services/org.apache.seatunnel.api.configuration.ConfigAdapter`.
3. Put the jar into the `lib` directory of the SeaTunnel distribution, then submit the job with the
   extension it declares: `bin/seatunnel.sh --config job.yaml -e local`.

Keep these rules in mind:

- The extension is the contract. A `.conf` file always goes to the HOCON parser, so a custom format
  needs its own extension.
- `loadConfig` returns a nested map that is converted to the same internal representation as HOCON.
  Connector sections must therefore be arrays whose entries carry `plugin_name`, for example
  `"source": [{"plugin_name": "FakeSource"}]`; the `source { FakeSource { ... } }` block style is a
  HOCON-only shortcut.
- Dotted keys such as `job.mode` are treated as paths, while keys that are not valid paths, for
  example a schema field named `^t_nova_.*$`, are kept as literal keys.
- `seatunnel-config-sql` is a complete reference implementation of the SPI.

:::tip
`ConfigBuilder` logs the adapter it selected, for example `With config adapter spi
org.apache.seatunnel.config.sql.SqlConfigAdapter`. That log line is the quickest way to confirm that
your jar is on the classpath and that the extension was matched.
:::

## Config Variable Substitution

In a config file, we can define variables and replace them at runtime. However, note that only HOCON format files are supported.

### Usage of Variables:
- `${varName}`: If the variable is not provided, an exception will be thrown.
- `${varName:}`: If the variable is not provided, an empty string will be used.
- `${varName:default}`: If the variable is not provided, the default value will be used.
  - Default values must be static literals, any unresolved placeholder contained is disallowed, placeholders inside quotes will be preserved as literal text.
  - Duplicate placeholder keys in the configuration file must have identical default values, either none of the occurrences has a default value, or all default values must be identical.
  - **Do not assign a JSON-formatted default value directly to a top-level `source` / `transform` / `sink` node or to a plugin node**, such as `source=${db_source:[{...},{...}]}` or `jdbc=${mysql_source:{...}}`. Put the placeholder on an **option inside** the plugin instead, such as `table_list=${mysql_tables:[{...},{...}]}`.
  - Placeholder with a plain default value should be enclosed in double quotes, such as `username="${username:root}"`.
  - If default variable value must contain double quotes as content (like JSON), it needs to be wrapped in triple quotes, JSON example as follows:

    `properties = """${mysql_props:{"useSSL":"false","connectionTimeZone":"Asia/Shanghai","serverTimezone":"UTC","allowPublicKeyRetrieval":"true"}}"""`

If you do not set the variable value through `-i`, you can also pass the value by setting the system environment variables. Variable substitution supports obtaining variable values through environment variables.
For example, you can set the environment variable in the shell script as follows:
```shell
export varName="value with space"
```
Then you can use the variable in the config file.

If you set a variable without a default value in the configuration file but do not pass it during execution, the value of the variable will be retained and the system will not throw an exception. But please ensure that other processes can correctly parse the variable value. For example, ElasticSearch's index needs to support a format like '${xxx}' to dynamically specify the index. If other processes are not supported, the program may not run properly.


### Example:
```hocon
env {
  job.mode = "BATCH"
  job.name = ${jobName}
  parallelism = 2
}

source {
  FakeSource {
    plugin_output = "${resName:fake_test}_table"
    row.num = "${rowNum:50}"
    string.template = ${strTemplate}
    int.template = [20, 21]
    schema = {
      fields {
        name = "${nameType:string}"
        age = ${ageType}
      }
    }
  }
}

transform {
    sql {
      plugin_input = "${resName:fake_test}_table"
      plugin_output = "sql"
      query = "select * from ${resName:fake_test}_table where name = '${nameVal}' "
    }

}

sink {
  Console {
     plugin_input = "sql"
     username = ${username}
     password = ${password}
  }
}
```

In the configuration above, we have defined several variables like `${rowNum}`, `${resName}`. We can replace these parameters using the following shell command:

```shell
./bin/seatunnel.sh -c <this_config_file> 
-i jobName='this_is_a_job_name' 
-i strTemplate=['abc','d~f','hi'] 
-i ageType=int
-i nameVal=abc 
-i username=seatunnel=2.3.1 
-i password='$a^b%c.d~e0*9(' 
-m local
```

In this case, `resName`, `rowNum`, and `nameType` are not set, so they will take their default values.

The final submitted configuration would be:

```hocon
env {
  job.mode = "BATCH"
  job.name = "this_is_a_job_name"
  parallelism = 2
}

source {
  FakeSource {
    plugin_output = "fake_test_table"
    row.num = 50
    string.template = ['abc','d~f','hi']
    int.template = [20, 21]
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

transform {
    sql {
      plugin_input = "fake_test_table"
      plugin_output = "sql"
      query = "select * from fake_test_table where name = 'abc' "
    }

}

sink {
  Console {
     plugin_input = "sql"
     username = "seatunnel=2.3.1"
     password = "$a^b%c.d~e0*9("
    }
}
```

### Important Notes:
- To avoid unexpected data synchronization errors, duplicate keys are not allowed in the `-i` parameters.
- If a value contains commas, it must be wrapped with `\"`. For example: `-i read_cols=\"id,name\"`. However, array types do not require wrapping with `\"`; for example: `-i include_fields=[id,name]`.
- If a value contains special characters like `(`, enclose it in single quotes (`'`).
- If the value is a map type, you can pass it as a JSON string, which supports arrays and JSON objects nested to any depth. You can format the parameter value by enclosing in a pair of single quotes as follows:

  `-i mysql_properties='{"connectTimeout":"5000","connectionTimeZone":"UTC","serverTimezone":"UTC","useSSL":"false","allowPublicKeyRetrieval":"true"}'`
- JSON parameter values now support only the standard JSON format: a colon (:) must be used as the key-value separator, and an equals sign (=) is no longer accepted. For example, usea='{"k1":"v1","k2":"v2"}'; the forma='{"k1"="v1","k2"="v2"}'will fail.
- If the value is an array with map inside, json parameters should be enclosed in single quotes (`\'`):

  `-i table_list=['{"table_path":"movie_lens.tags_test"}','{"table_path":"movie_lens.ml_*","use_regex":"true"}']`
- If the value is a map with array inside, the array parameter format inside the JSON must adhere to JSON format specifications. Keys must be enclosed in double quotes, while elements within the array can be either quoted or unquoted, as they will be parsed automatically:
  
  `-i table_filter='{"plugin_input":"mysql_source","plugin_output":"filter","include_fields":["movie_id","unix_time"]}'`
- Placeholders within the JSON content of parameter values will not be resolved or replaced; they will be preserved as-is as part of the content.
- Since user variables now support complex types such as *List* and *Map*, it is highly recommended to carefully review the configuration parameter types for connectors or plugins ([connectors](../../connectors),[transforms](../../transforms)) before passing parameters. Please ensure that parameters are strictly formatted to match the corresponding types to avoid **parameter malformation** caused by type conversion.
- If the substitution variable contains double or single quotes (e.g., `"resName"` or `"nameVal"`), you need to include them with the value.
- The value cannot contain spaces (`' '`). For example, `-i jobName='this is a job name'` will be replaced with `job.name = "this"`. You can use environment variables to pass values with spaces.
- For dynamic parameters, you can use the following format: `-i date=$(date +"%Y%m%d")`.
- Cannot use specified system reserved characters; they will not be replaced by `-i`, such as: `${database_name}`, `${schema_name}`, `${table_name}`, `${schema_full_name}`, `${table_full_name}`, `${primary_key}`, `${unique_key}`, `${field_names}`, `${partition_keys}`. For details, please refer to [Sink Parameter Placeholders](../configuration/sink-options-placeholders.md).

## What's More

- Start writing your own config file now, choose the [connector](../../connectors/source-overview.md) you want to use, and configure it according to the connector documentation.
- See [JobEnvConfig](../configuration/JobEnvConfig.md) when you need engine-specific settings.
- See [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md) if you want the full syntax details.
