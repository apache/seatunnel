# 配置文件简介

如果您正在编写第一个真正可用的 SeaTunnel 作业，这一页最重要的目标，就是帮您先理解几乎所有配置里都会出现的四个部分：`env`、`source`、`transform`、`sink`。

SeaTunnel 支持 `hocon`、`json` 和 `SQL` 三种配置格式。其中 **HOCON** 是快速开始和生产示例中最常见的格式。SQL 格式请参考 [SQL 配置文件](../configuration/sql-config.md)。

如果您还没有跑通过第一个任务，建议先阅读 [快速入门总览](../../getting-started/overview.md) 和 [SeaTunnel 引擎快速开始](../../getting-started/locally/quick-start-seatunnel-engine.md)，再回到这一页。

## 例子

继续往下看之前，您可以先在发布包的 `config` 目录，或者 [这里](https://github.com/apache/seatunnel/tree/dev/seatunnel-e2e/seatunnel-connector-v2-e2e/connector-jdbc-e2e/connector-jdbc-e2e-part-1/src/test/resources) 查看示例配置。

## 配置文件结构

配置文件类似下面这个例子：

:::caution 警告

旧的配置名称 `result_table_name`/`source_table_name` 已经过时，请尽快迁移到新名称 `plugin_output`/`plugin_input`。

:::

### HOCON 示例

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

大多数 SeaTunnel 作业都会遵循 `env`、`source`、`transform`、`sink` 这四段结构。只要先理解这四段，后面读快速开始、连接器示例和真实任务配置都会容易很多。

### `env`：作业与引擎参数

`env` 用来放作业级和引擎级参数，比如 `job.mode`、`parallelism`、checkpoint 相关配置，以及引擎特有参数。

公共参数可以直接配置；引擎专属参数则按前缀区分。Flink 和 Spark 的具体写法请参考 [JobEnvConfig](../configuration/JobEnvConfig.md)。

`env` 里最常用的参数包括：

- `job.mode`：指定任务运行在 `BATCH` 或 `STREAMING` 模式
- `job.name`：设置任务名称，方便在引擎和界面里识别
- `parallelism`：控制 SeaTunnel 读取和写入时使用的并行度
- `checkpoint.interval`：为流式任务开启周期性 checkpoint
- `checkpoint.timeout`：限制单次 checkpoint 最长允许执行多久
- `jars`：加载任务依赖的额外第三方 JAR 包
- `shade.identifier`：指定配置加密或解密所使用的方式

如果您想查看完整参数列表、引擎专属前缀和更多示例，请继续阅读 [JobEnvConfig](../configuration/JobEnvConfig.md)。

#### 供插件使用的作业级变量

**整个 `env` 块**都会传递给插件工厂，任意顶层 key 都可以读取：

```hocon
env {
  job.mode = "BATCH"
  my_key = "my_value"
}
```

在 Zeta 引擎中：

- `TableSourceFactory`、`TableSinkFactory`、`MultiTableSinkFactory`、`TableTransformFactory` 的实现可以通过 `context.getEnvOptions()` 读取所有 env key，例如 `context.getEnvOptions().get(Options.key("my_key").stringType())`。
- `env` 是开放 map：除引擎已声明的选项外允许用户自定义 key，`--check` 会放行这些 key（已声明选项仍做类型与必填校验，但可选 env 选项的拼写错误不会再被提示）。这些值通过独立的 `getEnvOptions()` 视图提供给工厂，因此不受 OptionRule 校验和 sink 表名占位符重写的影响。
- 如果插件在运行期需要这些参数，请从工厂上下文复制到随作业下发、可序列化的 source/sink/transform 对象中。

限制说明：

- Flink 和 Spark 执行时，插件工厂目前拿到的是空 env，该能力仅在 Zeta 引擎生效。
- `env` 块不参与配置加解密（`ConfigShadeUtils` 只处理 `source`、`sink` 和 `transform`），因此不要在其中放置加密值或敏感信息。

### `source`：数据读取入口

`source` 用来定义 SeaTunnel 从哪里读取数据。一个作业中可以同时声明多个 source。每个连接器都有自己的参数，同时也有一些通用的链路字段，例如 `plugin_output`，它用于给当前 source 产出的数据集命名，方便后续模块引用。

完整列表请查看 [数据来源连接器](../../connectors/source-overview.md)。

### `transform`：中间处理步骤

`transform` 是可选的。当您需要做字段映射、过滤、类型转换、SQL 处理，或者其它中间加工时，就使用这一层；如果不需要，也可以直接从 source 到 sink，例如下面这样：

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

和 source 一样，每个 transform 也有自己的专属参数。完整列表请查看 [数据转换目录](../../transforms/overview.md)。

### `sink`：数据写入目标

`sink` 用来定义处理后的数据写到哪里去。它和 source 很相似，但更关注写入行为、目标表结构、提交方式以及投递保证。

完整列表请查看 [数据写入连接器](../../connectors/sink-overview.md)。

### `plugin_output` 和 `plugin_input` 是怎么工作的

当一个作业里同时存在多个 source、transform 或 sink 时，SeaTunnel 需要知道“哪一份数据流向下一步的哪个模块”。这就是 `plugin_output` 和 `plugin_input` 的作用。

- `plugin_output` 给当前 source 或 transform 产出的数据集命名
- `plugin_input` 告诉下游 transform 或 sink 应该消费哪一个上游数据集

如果只是单一 source 的简单链路，很多时候可以省略它们，因为 SeaTunnel 会按默认约定自动把上一个模块的输出继续往下传递。

### 配置键与路径表达式

SeaTunnel 的配置路径分隔符是 `->`，因此 `a->b = 1` 表示嵌套的 `a.b`，而 `job.mode` 中的点号属于键名本身；加载配置文件时所有键都会经过该路径解析器，包括通过配置适配器读取的配置，以及为 `-i` 变量替换服务的内部重新解析（即使没有传入任何 `-i` 值也会执行）。合法的路径表达式仍会按路径解析（引号会被去除、未加引号的首尾空白会被裁剪），因此加引号的 `"a->b" = 1` 会被存为嵌套的 `a.b`；解析器拒绝的键则会作为单个字面键保留，而不会导致加载失败，例如正则字段名 `^t_nova_.*$`，或包含 `$`、`:`、`${...}` 的键。HOCON 本身也会把其中部分字符当作语法，因此这类键必须在文件中加引号：应写 `"$systemId" = "string"`，而不是 `$systemId = "string"`。REST 提交遵循同一规则，详见 [REST API V2](../../engines/zeta/rest-api-v2.md)。

## 多行文本支持

`hocon`支持多行字符串，这样就可以包含较长的文本段落，而不必担心换行符或特殊格式。这可以通过将文本括在三层引号 **`"""`** 中来实现。例如:

```
var = """
Apache SeaTunnel is a
next-generation high-performance,
distributed, massive data integration tool.
"""
sql = """ select * from "table" """
```

## JSON 格式支持

在编写配置文件之前，请确保配置文件的名称应以 `.json` 结尾。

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

## 支持的格式与自定义适配器

SeaTunnel 根据配置文件扩展名选择解析器：

| 扩展名 | 格式 | 提供方 |
|---|---|---|
| `.conf`，或下表未列出的其他扩展名 | HOCON | 内置，默认格式 |
| `.json` | JSON | 内置，按 JSON 模式解析 |
| `.sql` | SQL | `seatunnel-config-sql` 适配器 |

三种格式使用同一条提交命令：

```shell
bin/seatunnel.sh --config job.conf -e local
bin/seatunnel.sh --config job.json -e local
bin/seatunnel.sh --config job.sql -e local
```

扩展名匹配由 `ConfigAdapter` SPI 实现，因此新增一种格式不需要修改 SeaTunnel 本身：你可以自己提供
一个适配器。

### 编写自定义适配器

1. 实现 `org.apache.seatunnel.api.configuration.ConfigAdapter`：

```java
public class YamlConfigAdapter implements ConfigAdapter {

    @Override
    public String[] extensionIdentifiers() {
        return new String[] {"yaml", "yml"};
    }

    @Override
    public Map<String, Object> loadConfig(Path configFilePath) {
        // 解析文件，返回与文档结构一致的嵌套 Map
    }
}
```

2. 为 `ServiceLoader` 注册实现。SeaTunnel 自带的适配器使用 `@AutoService(ConfigAdapter.class)`；
   如果不使用该注解，请把类的全限定名写入
   `META-INF/services/org.apache.seatunnel.api.configuration.ConfigAdapter`。
3. 把 jar 放到 SeaTunnel 发行包的 `lib` 目录，然后用它声明的扩展名提交作业：
   `bin/seatunnel.sh --config job.yaml -e local`。

需要注意：

- 扩展名就是契约。`.conf` 永远交给 HOCON 解析器，所以自定义格式必须使用自己的扩展名。
- `loadConfig` 返回的嵌套 Map 会被转换成与 HOCON 相同的内部表示。因此 source/transform/sink 必须
  使用数组形式，并在每个元素里写 `plugin_name`，例如
  `"source": [{"plugin_name": "FakeSource"}]`；`source { FakeSource { ... } }` 这种块写法只适用于
  HOCON。
- `job.mode` 这类带点号的 key 会按路径处理；而 `^t_nova_.*$` 这类不是合法路径的 key 会作为字面量
  保留。
- `seatunnel-config-sql` 是该 SPI 的完整参考实现。

:::tip
`ConfigBuilder` 会打印实际选中的适配器，例如 `With config adapter spi
org.apache.seatunnel.config.sql.SqlConfigAdapter`。这是确认自定义 jar 是否在类路径上、扩展名是否匹配
的最快方式。
:::

## 配置变量替换

在配置文件中，我们可以定义一些变量并在运行时替换它们。但请注意，目前仅支持 HOCON 格式的文件。

### 变量使用方法：
 - `${varName}`，如果变量未传值，则抛出异常。
 - `${varName:default}`，如果变量未传值，则使用默认值。如果设置默认值则变量需要写在双引号中。
 - `${varName:}`，如果变量未传值，则使用空字符串。

如果您不通过`-i`设置变量值，也可以通过设置系统的环境变量传值，变量替换支持通过环境变量获取变量值。
例如，您可以在shell脚本中设置环境变量如下：
```shell
export varName="value with space"
```
然后您可以在配置文件中使用变量。

如果您在配置文件中设置了没有默认值的变量，但在执行过程中未传递该变量，则会保留该变量值，系统不会抛出异常。但请您需要确保其他流程能够正确解析该变量值。例如，ElasticSearch的索引需要支持`${xxx}`这样的格式来动态指定索引。若其他流程不支持，程序可能无法正常运行。

### 示例：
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

在上述配置中,我们定义了一些变量,如 ${rowNum}、${resName}。
我们可以使用以下 shell 命令替换这些参数:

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

其中 `resName`，`rowNum`，`nameType` 我们未设置，他将获取默认值


然后最终提交的配置是:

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

### 注意事项:
- 为了避免非预期的数据同步错误，`-i` 传参不能出现重复的key。
- 如果值包含逗号，需要用`\"`包裹起来，如 `-i read_cols=\"id,name\"`，但list和map类型不需要用`\"`包裹，如`-i include_fields=[id,name]`。
- 如果值包含特殊字符，如`(`，请使用`'`引号将其括起来。
- 如果值是map类型，可以使用json传参，参数值支持任意深度的数组和json嵌套。参数值使用单引号包裹标准json，如下：

  `-i mysql_properties='{"connectTimeout":"5000","connectionTimeZone":"UTC","serverTimezone":"UTC","useSSL":"false","allowPublicKeyRetrieval":"true"}'`
- json参数值兼容hocon语法，可以用等号(`=`)代替冒号(`:`), 如 `a='{"k1"="v1","k2"="v2"}'` 与`a='{"k1":"v1","k2":"v2"}'` 等效，但仍然建议用冒号。

- 如果值是array中包含map类型，json参数需要用单引号(`\'`)包裹：

  `-i table_list=['{"table_path":"movie_lens.tags_test"}','{"table_path":"movie_lens.ml_*","use_regex":"true"}']`
- 如果值是map中包含array类型，json内部的array参数格式需要遵循json格式规范，key要带上双引号，array中的元素可以带引号也可以不带，会自动解析：

  `-i table_filter='{"plugin_input":"mysql_source","plugin_output":"filter","include_fields":["movie_id","unix_time"]}'`
- 参数值的json内容中的占位符不会被解析，会作为内容的一部分原样保留。
- 如果替换变量包含`"`或`'`(如`"resName"`和`"nameVal"`)，需要添加`"`。
- 值不能包含空格`' '`。例如, `-i jobName='this is a job name'`将被替换为`job.name = "this"`。 你可以使用环境变量传递带有空格的值。 
- 如果要使用动态参数,可以使用以下格式: `-i date=$(date +"%Y%m%d")`。
- 不能使用指定系统保留字符，它将不会被`-i`替换，如:`${database_name}`、`${schema_name}`、`${table_name}`、`${schema_full_name}`、`${table_full_name}`、`${primary_key}`、`${unique_key}`、`${field_names}`、`${partition_keys}`。具体可参考[Sink参数占位符](../configuration/sink-options-placeholders.md)
## 此外

- 现在就可以开始写自己的配置文件，选择要使用的 [连接器](../../connectors/source-overview.md)，再按对应文档填写参数。
- 如果您需要按引擎配置参数，请继续阅读 [JobEnvConfig](../configuration/JobEnvConfig.md)。
- 如果您想了解更完整的语法细节，请查看 [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md)。
