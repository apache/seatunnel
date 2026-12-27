import ChangeLog from '../changelog/connector-jdbc.md';

# JDBC

## 描述

JDBC Source 通过数据库厂商提供的 JDBC 驱动读取表或自定义查询结果，支持列投影、行过滤、并行快照读取，以及在一个 Source 配置中读取多张表。

JDBC Source 是有界数据源：它读取数据库查询当前可见的数据后结束。如果任务需要持续捕获后续的新增、更新和删除，请使用对应的 CDC Connector。

第一次配置 JDBC Source 时，请先阅读[选择读取模式](#选择读取模式)和[快速入门](#快速入门postgresql)，再按需查阅后面的完整参数说明。

## GoldenDB

使用 GoldenDB 驱动以及兼容 MySQL 的 JDBC 方言和 catalog 时，请显式设置 `dialect = "GoldenDB"`，并配置与驱动匹配的驱动类和 URL，例如：

```hocon
url = "jdbc:goldendb://goldendb-host:3306/example"
driver = "com.goldendb.jdbc.Driver"
dialect = "GoldenDB"
```

请自行安装与数据库版本兼容的 GoldenDB JDBC 驱动；驱动类名和支持的 URL 格式以实际版本为准。提供 MySQL 协议的 GoldenDB 部署也可以使用兼容的 MySQL JDBC 驱动和 `jdbc:mysql://` URL，此时会选择现有的 MySQL 方言。未显式指定方言的既有 `jdbc:goldendb:` 配置仍使用通用方言。MySQL catalog 要求配置 `username` 和 `password`，且不会将 JDBC `properties` 映射传给 catalog 连接。生产使用前请针对实际 GoldenDB 版本验证 SQL、数据类型和事务行为；MySQL 测试不能代替 GoldenDB 数据库及驱动的验证。

## 使用依赖

先安装 `connector-jdbc` 插件：

```plugin_config
--seatunnel-connectors--
connector-jdbc
--end--
```

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
```

不同数据库厂商的 JDBC 驱动具有不同的许可证和再分发条款，而且驱动版本还必须同时兼容数据库和 Java 运行时，因此 SeaTunnel 不会统一内置所有 JDBC 驱动。请自行下载合适的驱动，并在启动任务前把 JAR 放入对应引擎的目录。

### Spark 和 Flink 引擎

把 JDBC 驱动放到每个 SeaTunnel 执行节点的 `${SEATUNNEL_HOME}/plugins/Jdbc/lib/`。

### Zeta 引擎

把 JDBC 驱动放到每个 SeaTunnel 节点的 `${SEATUNNEL_HOME}/lib/`，然后重启受影响的 SeaTunnel 进程，让驱动进入类路径。

常用驱动类名和下载地址见[驱动参考](#驱动参考)。

## 选择读取模式

配置并行读取前，先选择单表或多表布局。单表布局中，`table_path` 和 `query` 可以单独使用，也可以组合使用；多表 `table_list` 与顶层 `table_path`、`query` 互斥。

| 使用场景 | 配置方式 | 行为 |
|----------|----------|------|
| 读取单表，并自动发现 schema 和动态分片 | `table_path` | 推荐用于整表快照。SeaTunnel 读取表元数据；表存在可用分片键时，通过 `split.size` 控制分片大小。 |
| 自定义读取列、JOIN 或数据库表达式 | `query`，可以同时配置 `table_path` | SeaTunnel 执行用户提供的 SQL。需要明确表身份和元数据时可同时配置 `table_path`。部分 JOIN 无法安全推断查询主键，详见 [Query 与主键注意事项](#query-与主键注意事项)。 |
| 读取多张表或按表名模式匹配 | `table_list` | 每一项可以配置 `table_path`、可选 `query` 和分片参数。使用 `table_list` 时，不能再配置顶层 `table_path` 或 `query`。 |

只有需要给所有选中表或查询追加同一过滤条件时才使用 `where_condition`。它必须以 `where` 开头，例如 `where updated_at >= '2026-01-01'`。

## 快速入门：PostgreSQL

下面从 PostgreSQL 读取三行数据，并通过 Console Sink 输出到 SeaTunnel 日志。

1. 按照[使用依赖](#使用依赖)的说明放置兼容版本的 PostgreSQL JDBC 驱动。

2. 使用 PostgreSQL 管理员账号连接已有的 `sales` 数据库，创建专用教程表，并为只读账号授权。如果 `seatunnel_reader` 已经存在，请省略 `CREATE ROLE` 并复用该账号：

```sql
CREATE ROLE seatunnel_reader WITH LOGIN PASSWORD 'change_me';

DROP TABLE IF EXISTS public.seatunnel_jdbc_source_quick_start;

CREATE TABLE public.seatunnel_jdbc_source_quick_start (
  id BIGINT PRIMARY KEY,
  customer_name VARCHAR(100) NOT NULL,
  amount DECIMAL(10, 2) NOT NULL
);

INSERT INTO public.seatunnel_jdbc_source_quick_start VALUES
  (1, 'Alice', 120.50),
  (2, 'Bob', 80.00),
  (3, 'Carol', 42.00);

GRANT CONNECT ON DATABASE sales TO seatunnel_reader;
GRANT USAGE ON SCHEMA public TO seatunnel_reader;
GRANT SELECT ON TABLE public.seatunnel_jdbc_source_quick_start TO seatunnel_reader;
```

`DROP TABLE` 用于保证教程数据可以重复初始化，请勿对业务表执行这条语句。

3. 把下面的任务保存为 `${SEATUNNEL_HOME}/config/jdbc-source-quick-start.conf`，并按实际环境替换主机、账号和数据库名。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:postgresql://postgresql.example.com:5432/sales"
    driver = "org.postgresql.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    query = "SELECT id, customer_name, amount FROM public.seatunnel_jdbc_source_quick_start ORDER BY id"
  }
}

sink {
  Console {}
}
```

4. 运行任务：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/jdbc-source-quick-start.conf -m local
```

5. 确认 Console Sink 输出包含以下字段值：

| id | customer_name | amount |
|----|---------------|-------:|
| 1 | Alice | 120.50 |
| 2 | Bob | 80.00 |
| 3 | Carol | 42.00 |

如果任务在读取数据前失败，请先检查[故障排查](#故障排查)。

:::note

连接 MariaDB 时，请使用 MariaDB Connector/J 以及匹配的 URL 和驱动：

```hocon
url = "jdbc:mariadb://localhost:3306/database"
driver = "org.mariadb.jdbc.Driver"
```

不要使用 MySQL Connector/J 和 `jdbc:mysql:` URL 连接 MariaDB。该配置会选择 MySQL 方言，可能将 MariaDB 服务端版本判定为不支持的 MySQL 版本。

:::

## 关键特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [ ] [流](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

JDBC Source 是有界（bounded）数据源：完成一次快照读取后即结束。如果作业需要持续捕获后续的插入、更新和删除，请使用 CDC source 连接器。

- [x] [列投影](../../introduction/concepts/connector-v2-features.md)

使用 `query` 可以只读取需要的列。

- [x] [并行性](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户自定义split](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表读取](../../introduction/concepts/connector-v2-features.md)

## 选项

`url` 和 `driver` 始终必填。由于部分数据库允许无认证连接，账号和密码不是统一必填项。请选择顶层单表布局或 `table_list`；顶层 `table_path` 与 `query` 可以组合使用。账号建议使用规范键 `username`，历史配置中的 `user` 仍作为兼容键继续支持。

| 参数名                                       | 类型    | 必须   | 默认值   | 描述                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
|--------------------------------------------|---------|------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                                        | String  | 是    | -       | JDBC 连接的 URL。参考示例：jdbc:postgresql://localhost/test。历史配置键 `base-url` 仍作为兼容键支持。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| driver                                     | String  | 是    | -       | 用于连接到远程数据源的 jdbc 类名，如果您使用 MySQL，值为 `com.mysql.cj.jdbc.Driver`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| username                                   | String  | 否    | -       | 数据库账号。历史配置键 `user` 仍作为兼容键支持。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| password                                   | String  | 否    | -       | 数据库账号的密码。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| query                                      | String  | 否    | -       | 要执行的 SQL。需要同时明确表身份和元数据时，可以与 `table_path` 组合使用。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| compatible_mode                            | String  | 否    | -       | 数据库的兼容模式，当数据库支持多种兼容模式时需要。<br/> 例如，使用 OceanBase 数据库时，需要将其设置为 'mysql' 或 'oracle'。<br/> 使用 starrocks 时，需要将其设置为 `starrocks`                                                                                                                                                                                                                                                                                                                                                                                                             |
| dialect                                    | String  | 否    | -       | 指定的方言。设置后，取值必须是下方方言列表中的名称（不区分大小写），并优先于根据 url 推断的方言；未设置时根据 url 推断方言。<br/> 注意：StarRocks 不是方言名称，使用 StarRocks 时请保持 `dialect` 不设置，并将 `compatible_mode` 设置为 `starrocks`。Inceptor 也不是方言名称，使用 Inceptor 时请保持 `dialect` 不设置或将 `dialect` 设置为 `HIVE`，并将 `compatible_mode` 设置为 `inceptor`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| connection_check_timeout_sec               | Int     | 否    | 30      | 等待用于验证连接的数据库操作完成的时间（秒）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| connect_timeout_ms                         | Int     | 否    | 86400000 | 建立 JDBC 连接时的连接超时时间，单位毫秒。`0` 表示使用驱动默认值（不显式设置超时）。当前该参数仅 Hive 方言生效，其他方言会忽略。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| socket_timeout_ms                          | Int     | 否    | 86400000 | JDBC 连接建立后的 socket 读取超时时间，单位毫秒。`0` 表示使用驱动默认值（不显式设置超时）。当前该参数仅 Hive 方言生效，其他方言会忽略。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| partition_column                           | String  | 否    | -       | 用于分割数据的列名。按该列分片时，该列为 NULL 的行不属于任何分片范围或哈希桶，不会被读取，请选择不含 NULL 值的列。设置 `enable_concurrent_read = false` 时表不分片，这些行也会被读取。CockroachDB 的哈希分片会把 NULL 放入一个桶，这些行也会被读取。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| partition_upper_bound                      | String  | 否    | -       | query 分区读取使用的闭区间上界。未配置时，SeaTunnel 会从源表查询最大值。对于 DATE 分区列，支持 ISO-8601 日期字符串（`yyyy-MM-dd`）或兼容历史配置的 epoch-day 数字。                                                                                                                                                                                                                                                                                                                                                                                                             |
| partition_lower_bound                      | String  | 否    | -       | query 分区读取使用的闭区间下界。未配置时，SeaTunnel 会从源表查询最小值。对于 DATE 分区列，支持 ISO-8601 日期字符串（`yyyy-MM-dd`）或兼容历史配置的 epoch-day 数字。                                                                                                                                                                                                                                                                                                                                                                                                             |
| partition_num                              | Int     | 否    | 10      | 顶层 `query` 与 `partition_column` 触发 fixed splitter 时的分片数，无论是否同时配置 `table_path`。动态 `table_path` 和 `table_list` 布局改用 `split.size`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| decimal_type_narrowing                     | Boolean | 否    | true    | 十进制类型缩小，如果为 true，十进制类型将缩小为 int 或 long 类型（如果没有精度损失）。目前仅支持 Oracle。请参考下面的 `decimal_type_narrowing`                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| int_type_narrowing                         | Boolean | 否    | true    | Int 类型缩小，如果为 true，tinyint(1) 类型将缩小为布尔类型（如果没有精度损失）。目前支持 MySQL。请参考下面的 `int_type_narrowing`                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| numeric_special_value_as_null              | Boolean | 否    | false   | 数值特殊值按 null 读取，如果为 true，无法表示为 BigDecimal 的数值特殊值（NaN、Infinity、-Infinity）将按 null 读取。目前仅支持 PostgreSQL。请参考下面的 `numeric_special_value_as_null`                                                                                                                                                                                                                                                                                                                                                                                                       |
| handle_blob_as_string                      | Boolean | 否    | false   | 如果为 true，BLOB 类型将转换为 STRING 类型。**仅支持 Oracle 数据库**。这对于处理超过默认大小限制的 Oracle 中的大 BLOB 字段很有用。将 Oracle 的 BLOB 字段传输到 Doris 等系统时，将其设置为 true 可以使数据传输更高效。                                                                                                                                                                                                                                                                                                                                                                                                                             |
| use_kerberos                               | Boolean | 否    | false   | 是否为 JDBC 连接启用 Kerberos 认证。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| kerberos_principal                         | String  | 否    | -       | `use_kerberos = true` 时使用的 Kerberos principal。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| kerberos_keytab_path                       | String  | 否    | -       | `use_kerberos = true` 时使用的 Kerberos keytab 文件路径。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| krb5_path                                  | String  | 否    | /etc/krb5.conf | Kerberos krb5 配置文件路径。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| access_key_id                              | String  | 否    | -              | AWS 认证使用的 access_key_id。仅在 `dialect = "Dsql"`（Amazon Aurora DSQL）时有效。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| secret_access_key                          | String  | 否    | -              | AWS 认证使用的 secret_access_key。仅在 `dialect = "Dsql"`（Amazon Aurora DSQL）时有效。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| region                                     | String  | 否    | -              | Amazon Aurora DSQL 集群所在的 AWS 区域。仅在 `dialect = "Dsql"` 时有效。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| use_select_count                           | Boolean | 否    | false   | 在动态块分割阶段使用 select count 来获取表计数，而不是其他方法。该参数目前仅在 Oracle 和 YashanDB 方言下生效。在这种情况下，当使用 sql 从分析表更新统计信息更快时，直接使用 select count                                                                                                                                                                                                                                                                                                                                                                                          |
| skip_analyze                               | Boolean | 否    | false   | 在动态块分割阶段跳过表计数分析。该参数目前仅在 Oracle 和 YashanDB 方言下生效。在这种情况下，您定期安排分析表 sql 来更新相关表统计信息，或您的表数据不经常更改                                                                                                                                                                                                                                                                                                                                                                                             |
| use_regex                                  | Boolean | 否    | false   | 控制 table_path 的正则表达式匹配。设置为 `true` 时，table_path 将被视为正则表达式模式。设置为 `false` 或未指定时，table_path 将被视为精确路径（无正则表达式匹配）。 |
| fetch_size                                 | Int     | 否    | 0       | 对于返回大量对象的查询，您可以配置查询中使用的行提取大小，以通过减少满足选择条件所需的数据库命中次数来提高性能。`0` 表示使用 JDBC 驱动的默认 fetch size。部分方言会覆盖该行为：MySQL 始终以流式方式读取并忽略该选项；Oracle 与 PostgreSQL 在取值不为正数时回退到内部默认值 `128`。 |
| properties                                 | Map     | 否    | -       | 其他连接配置参数，当 properties 和 URL 具有相同参数时，优先级由<br/>驱动程序的具体实现确定。例如，在 MySQL 中，properties 优先于 URL。                                                                                                                                                                                                                                                                                                                                                                                                     |
| table_path                                 | String  | 否    | -       | 表的完整路径。在单表布局中可以单独使用，也可以与 `query` 组合。<br/>示例：<br/>`- mysql: "testdb.table1" `<br/>`- oracle: "test_schema.table1" `<br/>`- sqlserver: "testdb.test_schema.table1"` <br/>`- postgresql: "testdb.test_schema.table1"`  <br/>`- iris: "test_schema.table1"`                                                                                                                                                                                                                                                                                                                                                                       |
| table_list                                 | Array   | 否    | -       | 要读取的表列表，您可以使用此配置代替 `table_path`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| where_condition                            | String  | 否    | -       | 所有表/查询的通用行过滤条件，必须以 `where` 开头。例如 `where id > 100`。当 `query` 投影未包含该过滤条件引用的列时，Source 会在主 `FROM` 前自动追加该列；对 UNION/INTERSECT/EXCEPT、GROUP BY/HAVING、DISTINCT、LIMIT、窗口函数以及 CTE 查询不做追加。 |
| split.size                                 | Int     | 否    | 8096    | 使用动态分片时每个 split 的目标行数，适用于 `table_path` 和 `table_list` 布局；不控制顶层 `query` 与 `partition_column` 的 fixed partition 模式。                                                                                                                                                                                                                                                                                                                                                                                           |
| split.even-distribution.factor.lower-bound | Double  | 否    | 0.05            | 不建议修改。<br/> 分片键分布因子的下界。该因子用于判断表数据是否均匀分布。如果计算出的分布因子大于或等于此下界（即 (MAX(id) - MIN(id) + 1) / 行数），则将优化为均匀分布的分片方式。否则，如果分布因子更小，则表将被视为非均匀分布，当预估的分片数超过 `sample-sharding.threshold` 指定的值时，将使用基于采样的分片策略。默认值为 0.05。  |
| split.even-distribution.factor.upper-bound | Double  | 否    | 100             | 不建议修改。<br/> 分片键分布因子的上界。该因子用于判断表数据是否均匀分布。如果计算出的分布因子小于或等于此上界（即 (MAX(id) - MIN(id) + 1) / 行数），则将优化为均匀分布的分片方式。否则，如果分布因子更大，则表将被视为非均匀分布，当预估的分片数超过 `sample-sharding.threshold` 指定的值时，将使用基于采样的分片策略。默认值为 100.0。 |
| split.sample-sharding.threshold            | Int     | 否    | 1000            | 此配置指定触发采样分片策略的预估分片数阈值。当分布因子超出 `split.even-distribution.factor.upper-bound` 和 `split.even-distribution.factor.lower-bound` 指定的范围，且预估分片数（计算方式为近似行数 / 分片大小）超过此阈值时，将使用采样分片策略。这有助于更高效地处理大数据集。默认值为 1000。                                                                                                                 |
| split.inverse-sampling.rate                | Int     | 否    | 1000            | 采样分片策略中使用的采样率的倒数。例如，如果此值设置为 1000，则表示在采样过程中应用 1/1000 的采样率。此选项提供了控制采样粒度的灵活性，从而影响最终的分片数量。在处理大数据集时尤为有用，此时较低的采样率可能更合适。默认值为 1000。                                                                                                            |
| split.allow-sampling                       | Boolean | 否    | true            | 是否启用基于采样的分片策略。当设置为 false 时，无论预估分片数是否超过阈值，系统都将回退到非均匀分片方式（迭代查询方式）。默认值为 true。                                                                                                                                                                                              |
| enable_concurrent_read                     | Boolean | 否    | true            | 是否在快照阶段启用基于分片的并发读取。当设置为 false 时，source 会跳过分片分析，并以单个 split 读取整张表，适合没有索引的表。默认值为 true。                                                                                                                                                                                          |
| split.hash-shard-parallelism-cap           | Boolean | 否        | true            | 是否将 String 分片键的哈希分片数限制为源插件显式设置的 `parallelism`。哈希分片条件会对分片列套用哈希函数，任何索引都无法命中，因此每个分片都会全表扫描；该上限用于限制这种读放大。源插件未显式配置 `parallelism` 时不生效，因为此时实际 Reader 数可能来自 env 块，连接器无法感知。 |
| split.string_split_mode                    | Enum    | 否    | sample          | 支持不同的字符串分割算法。默认使用 `sample`，通过采样字符串值来确定分割。可以切换为 `charset_based` 启用基于字符集的字符串分割算法。设置为 `charset_based` 时，算法假定 partition_column 的字符在 ASCII 32-126 范围内，覆盖了大多数基于字符的分割场景。                                                                                                                                                    |
| split.string-strategy                      | Enum    | 否    | -               | 控制 String 分区列的分片方式，可选值为 `none`、`hash`、`range`、`auto`。`range` 仅在方言验证排序语义后启用：MySQL 要求列使用 binary collation 且键值为固定长度的可打印 ASCII 字符串；Oracle 要求 `NLS_SORT=BINARY`、`NLS_COMP=BINARY`、列的 collation 为 `BINARY` 或 `USING_NLS_COMP`、数据库字符编码保持可打印 ASCII 的二进制排序，以及相同的键值限制；Oracle 的字符串 range 分片不接受自定义 `query`，因为物理表的元数据不能证明查询投影的排序和非空约束；`range` 会拒绝该配置，`auto` 会回退。Oracle 还要求 `table_path` 带 schema 限定（例如 `SCHEMA.TABLE`），以保证验证的列元数据属于实际读取的表；Oracle 的分片列还必须声明为 `NOT NULL`，因为 range 条件不会匹配 NULL 键值，这类行否则会被静默跳过，所以可空列会被 `range` 拒绝，`auto` 则回退。Oracle 会在每个 reader 连接上重新验证会话条件；若 reader 会话不安全，会在执行 range 条件前失败关闭。`range` 会拒绝不支持或不安全的配置。对于支持 range 分片的方言，`auto` 在验证通过时使用 range，否则回退为 hash；若方言不支持 hash，则使用单分片。没有经过验证的 range 支持的方言会拒绝 `range` 和 `auto`。未设置该参数时，SeaTunnel 保持现有 `split.string_split_mode` 行为。 |
| split.string_split_mode_collate            | String  | 否    | -               | 当 string_split_mode 设置为 `charset_based` 且表具有特殊排序规则时，指定要使用的排序规则。如果未指定，将使用数据库的默认排序规则。                                                                                                                                                                                                            |
| multi_table.failure_policy                 | Enum    | 否    | FAIL_FAST       | 多表作业的失败处理策略。`FAIL_FAST` 在任一表出错时中止整个作业。`CONTINUE_OTHER_TABLES` 在错误可以归因到单个表时隔离失败表，其余健康表继续运行。                                                                                                                                                                                            |
| common-options                             |         | 否    | -       | 源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md) 详见。                                                                                                                                                                                                                                                                                                                                                                                                                                 |

固定查询分片支持映射为 SeaTunnel DATE 类型的列，边界可使用 ISO 日期或整数 epoch-day。支持范围取决于方言映射；例如 Oracle DATE 映射为 TIMESTAMP，不在本次支持范围内。TIME、TIMESTAMP 和 TIMESTAMP_TZ 列不支持作为分片列；请选择受支持的列，或不设置 partition_column，以单个分片读取查询。

### 表匹配

请按照数据库方言要求填写完整表路径：

| 数据库类型 | 示例 |
|------------|------|
| MySQL | `sales.orders` |
| PostgreSQL 和 SQL Server | `sales.public.orders` |
| Oracle | `SALES.ORDERS` |

`use_regex = false` 表示精确匹配，也是最安全的默认方式。只有明确需要把 `table_path` 的表名部分作为正则表达式时，才设置 `use_regex = true`：

```text
table_path = "sales.orders_\\d+"
use_regex = true
```

HOCON 字符串中的正则反斜杠需要转义，因此正则中的 `\d+` 在配置文件里要写成 `\\d+`。最后一个未转义的点用于分隔数据库/schema 路径和表名模式。

许多 JDBC 驱动会把传给 `DatabaseMetaData` 的 schema 和表名参数当作 SQL `LIKE` 模式。SeaTunnel 会在发现元数据后再次精确核对标识符；对于大小写敏感的数据库，仍应确保配置与数据库中的真实标识符大小写完全一致。

:::note 视图与表匹配

精确的 `table_path`（`use_regex = false`）可以指向视图。在 DB2、Dameng、Oracle 和 SQL Server 上，SeaTunnel 会解析该视图，以视图的列作为源端 schema 并读取视图返回的行，与读取基础表的方式相同。例如 SQL Server 数据库 `shop` 中 schema `dbo` 下的视图 `v_order`：

```hocon
table_path = "shop.dbo.v_order"
```

模式匹配（`use_regex = true`）改为通过各方言列举表的查询来查找表，因此匹配模式是否会连带匹配到视图取决于方言，目前没有可以显式包含或排除视图的配置项：

- MySQL 和 PostgreSQL 会把视图和基础表列在一起，因此像 `db.*` 这样宽泛的匹配模式也会匹配到视图。
- DB2 只列出 `TYPE = 'T'` 的对象，SQL Server 通过 `TABLE_TYPE = 'BASE TABLE'` 过滤，匹配模式不会匹配到视图。
- Oracle 和 Dameng 从 `ALL_TABLES` 列举，视图不在其中，匹配模式不会匹配到视图。

在这些方言上读取视图，请用精确的 `table_path` 指定视图名，可以写在顶层，也可以写在 `table_list` 的某一项中。如果需要在任意方言下都只读取指定的基础表，建议直接在 `table_list` 中显式列出表名，而不要依赖宽泛的正则表达式。

通过 `table_path` 读取视图是对视图返回行的批量读取，不涉及 CDC：SQL Server CDC 连接器仍然只捕获表的变更。

:::

### decimal_type_narrowing

十进制类型缩小，如果为 true，十进制类型将缩小为 int 或 long 类型（如果没有精度损失）。目前仅支持 Oracle。

例如：

decimal_type_narrowing = true

| Oracle        | SeaTunnel |
|---------------|-----------|
| NUMBER(1, 0)  | Boolean   |
| NUMBER(6, 0)  | INT       |
| NUMBER(10, 0) | BIGINT    |

decimal_type_narrowing = false

| Oracle        | SeaTunnel      |
|---------------|----------------|
| NUMBER(1, 0)  | Decimal(1, 0)  |
| NUMBER(6, 0)  | Decimal(6, 0)  |
| NUMBER(10, 0) | Decimal(10, 0) |

### int_type_narrowing

Int 类型缩小，如果为 true，tinyint(1) 类型将缩小为布尔类型（如果没有精度损失）。目前支持 MySQL。

例如：

int_type_narrowing = true

| MySQL      | SeaTunnel |
|------------|-----------|
| TINYINT(1) | Boolean   |

int_type_narrowing = false

| MySQL      | SeaTunnel |
|------------|-----------|
| TINYINT(1) | TINYINT   |

### numeric_special_value_as_null

数值特殊值按 null 读取，如果为 true，无法表示为 BigDecimal 的数值特殊值（NaN、Infinity、-Infinity）将按 null 读取。目前仅支持 PostgreSQL。

注意：该选项仅在读取行数据时生效，不适用于分片范围查询，因此数值类型的分片列包含特殊值时仍可能导致任务失败。目前仅 PostgreSQL 及 `postgresLow` 兼容模式支持该选项。

eg:

numeric_special_value_as_null = true

### dialect [string]

指定的方言。设置后，取值必须是下方方言列表中的名称（不区分大小写），并优先于根据 url 推断的方言；未设置时根据 url 推断方言。例如，使用 MySQL 时，需要将其值设置为 `mysql`。注意：StarRocks 不是方言名称，使用 StarRocks 时请保持 `dialect` 不设置，并将 `compatible_mode` 设置为 `starrocks`。Inceptor 也不是方言名称，使用 Inceptor 时请保持 `dialect` 不设置或将 `dialect` 设置为 `HIVE`，并将 `compatible_mode` 设置为 `inceptor`。

如果未设置 `dialect` 且 url 无法被任何方言识别，SeaTunnel 会使用默认方言 `GenericDialect`；如果 `dialect` 设置了无法匹配任何受支持方言名称的值，任务初始化会直接失败而不是回退。只需确保您提供的驱动程序支持您想要连接的数据库。

#### 方言列表

|           | 方言名称 |          |
|-----------|---------|----------|
| Greenplum | DB2     | Dameng   |
| Gbase8a   | HIVE    | KingBase |
| MySQL     | OpenGauss | Oracle |
| Phoenix   | Postgres | Redshift |
| SapHana   | Snowflake | Sqlite |
| SqlServer | Tablestore | Teradata |
| Vertica   | OceanBase | XUGU |
| IRIS      | Presto | Highgo |
| YashanDB  | DSQL     | CockroachDB |
| DuckDB    | Sybase       |          |
| GoldenDB  | Generic      |          |
| Ingres    |              |          |

达梦 `NCHAR` 源字段会映射为 SeaTunnel `STRING`。
达梦 `TIMESTAMP WITH LOCAL TIME ZONE` 源字段会映射为 `TIMESTAMP_TZ`，`INTERVAL` 源字段会映射为 `STRING`。

### CockroachDB

使用现有 PostgreSQL JDBC 驱动，并显式配置 `dialect = "CockroachDB"`。未配置该选项时，`jdbc:postgresql:` URL 仍然选择 PostgreSQL 方言，不影响现有作业。

```hocon
Jdbc {
  url = "jdbc:postgresql://cockroachdb:26257/app?sslmode=verify-full"
  driver = "org.postgresql.Driver"
  dialect = "CockroachDB"
  username = "seatunnel"
  password = ${DB_PASSWORD}
  query = "SELECT id, customer, amount FROM public.orders"
  partition_column = "customer"
  partition_num = 4
  split.string-strategy = "hash"
}
```

请为驱动配置集群的受信任根证书。`sslmode=disable` 仅适用于临时的、不启用安全认证的本地测试集群。

CockroachDB 不支持 PostgreSQL 的 `HASHTEXT` 函数。本方言使用 `FNV32` 对 STRING 和 UUID 等分区键进行哈希分片，并将空键值分配到一个分区，避免漏读。由于 CockroachDB 的 `pg_class.reltuples` 为 null，分片器需要行数时使用 `COUNT(*)`，这可能扫描输入表或查询。如果单 Reader 足够，可设置 `enable_concurrent_read = false` 跳过分片分析。

字符串转换使用已发现的 schema 中的原生类型信息，而不是在游标打开期间查询结果集类型元数据。支持的读取场景无需启用预览参数 `multiple_active_portals_enabled`。显式 schema 未提供原生类型信息时，STRING 字段按普通字符串处理。

首期支持通过 `query` 或明确的 `table_path` 有界读取现有表，复用 PostgreSQL 驱动兼容的类型映射。CockroachDB 24.3 测试覆盖 INT8、STRING、DECIMAL、BOOL、BYTES、UUID 和空值。不包含正则目录发现、CDC 和 range/auto 字符串分片。数值分片和字符串哈希分片复用现有 JDBC 分片生命周期，无需新增驱动或连接器插件。

## 并行读取器

任务 `parallelism` 决定最多可以同时运行多少个 Reader；分片配置决定实际有多少个独立 split 可以分配给 Reader。

### 推荐方式：`table_path` 动态分片

整表快照建议配置 `table_path`，通常让 SeaTunnel 自动发现分片键。显式配置 `partition_column` 时优先使用该列；否则依次从主键和唯一索引中选择第一个受支持且为 NOT NULL 的列；可为空的列会被跳过并输出 WARN 日志，因为该列为 NULL 的行不会被读取。自动选择依据表的元数据判断列是否可为空，因此只适用于 `table_path` 读取：未配置 `partition_column` 的 `query` 使用一个分片读取。显式配置的 `partition_column` 按配置使用，不做此检查。支持 String、数值和 Date 类型的分片键。

`split.size` 表示每个分片的目标行数，并不是严格的行数上限，实际大小会受到键值分布和数据库统计信息影响。如果表没有可用的 NOT NULL 主键或唯一索引列，也没有显式 `partition_column`，即使任务并行度大于 1，该表仍然只有一个读取分片。

### String 分片键与哈希分片

当分片键是 String 列时，动态分片默认使用哈希分片。哈希分片条件会对分片列套用哈希函数，任何索引都无法命中，因此每个分片都会全表扫描，总扫描开销随分片数线性增长。`split.hash-shard-parallelism-cap`（默认 `true`）会把分片数限制为源插件显式设置的 `parallelism`：这样既能保证每个 Reader 都有分片可读，又把扫描放大限制在 Reader 数量级。源插件未显式配置 `parallelism` 时，连接器无法感知实际 Reader 数，因此不做限制。如需恢复更细粒度的分片，可设置 `split.hash-shard-parallelism-cap = false`；该上限只影响扫描开销，不改变分片覆盖的数据范围。

### 顶层 `query` 固定分区

只有顶层同时配置 `query` 和 `partition_column` 时才会使用旧版 fixed splitter，再通过 `partition_num` 控制分片数。分区列必须包含在 query 结果中。配置上下界可以避免额外执行 `MIN`/`MAX` 查询，但错误的边界会漏读源数据，因此只有确认完整数据范围时才应设置。

对 BIGINT、零标度 DECIMAL 等整数键使用固定分片时，各分片完整覆盖数值范围，不产生间隙或重叠。范围不能被 `partition_num` 整除时，剩余值仍会保留，各区间均位于上下界之内。

`table_list` 中的条目即使配置了 `query` 或分区参数，仍然使用动态分片。`split.size` 不影响顶层 fixed partition 模式。

### Query 与主键注意事项

SeaTunnel 为 `query` 推断主键时，会继承结果集第一列所属底层表的元数据。对于 JOIN 或多表查询，该主键不保证在完整结果集中唯一。此类查询应使用单 Reader，或者显式选择能够安全划分查询结果的分区列。

## Hive 元数据查询

对于 Hive，schema 发现会为尚未包含顶层 `LIMIT` 的 `SELECT` 和 `WITH` 查询添加顶层
`LIMIT 1`，保留原有投影和列名；已有顶层 `LIMIT` 的查询保持不变。此限制只用于 schema
发现，不会限制任务实际读取的数据量。服务端执行开销仍取决于查询计划，例如聚合查询仍需处理全部输入行。

## 驱动参考

下表仅作为起点。部署前应向数据库厂商确认驱动制品、许可证、数据库版本兼容性和 Java 版本兼容性。

| 数据源        | 驱动                                              | URL                                                                    | Maven                                                                                                                         |
|-------------|---------------------------------------------------|--------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| mysql             | com.mysql.cj.jdbc.Driver                            | jdbc:mysql://localhost:3306/test                                       | https://mvnrepository.com/artifact/mysql/mysql-connector-java                                                                 |
| postgresql        | org.postgresql.Driver                               | jdbc:postgresql://localhost:5432/postgres                              | https://mvnrepository.com/artifact/org.postgresql/postgresql                                                                  |
| dm                | dm.jdbc.driver.DmDriver                             | jdbc:dm://localhost:5236                                               | https://mvnrepository.com/artifact/com.dameng/DmJdbcDriver18                                                                  |
| phoenix           | org.apache.phoenix.queryserver.client.Driver        | jdbc:phoenix:thin:url=http://localhost:8765;serialization=PROTOBUF     | https://mvnrepository.com/artifact/com.aliyun.phoenix/ali-phoenix-shaded-thin-client                                          |
| oracle            | oracle.jdbc.OracleDriver                            | jdbc:oracle:thin:@localhost:1521/xepdb1                                | https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc8                                                            |
| sqlserver         | com.microsoft.sqlserver.jdbc.SQLServerDriver        | jdbc:sqlserver://localhost:1433                                        | https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc                                                         |
| sybase            | net.sourceforge.jtds.jdbc.Driver                    | jdbc:jtds:sybase://localhost:5000/master                               | https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds                                                                  |
| sqlite            | org.sqlite.JDBC                                     | jdbc:sqlite:test.db                                                    | https://mvnrepository.com/artifact/org.xerial/sqlite-jdbc                                                                     |
| gbase8a           | com.gbase.jdbc.Driver                               | jdbc:gbase://localhost:5258/test                                       | https://cdn.gbase.cn/products/30/p5CiVwXBKQYIUGN8ecHvk/gbase-connector-java-9.5.0.7-build1-bin.jar                            |
| starrocks         | com.mysql.cj.jdbc.Driver                            | jdbc:mysql://localhost:3306/test                                       | https://mvnrepository.com/artifact/mysql/mysql-connector-java                                                                 |
| db2               | com.ibm.db2.jcc.DB2Driver                           | jdbc:db2://localhost:50000/testdb                                      | https://mvnrepository.com/artifact/com.ibm.db2.jcc/db2jcc/db2jcc4                                                             |
| tablestore        | com.alicloud.openservices.tablestore.jdbc.OTSDriver | `jdbc:ots:https://<instance_name>.<region_id>.ots.aliyuncs.com/<instance_name>` | https://mvnrepository.com/artifact/com.aliyun.openservices/tablestore-jdbc                                           |
| saphana           | com.sap.db.jdbc.Driver                              | jdbc:sap://localhost:39015                                             | https://mvnrepository.com/artifact/com.sap.cloud.db.jdbc/ngdbc                                                                |
| doris             | com.mysql.cj.jdbc.Driver                            | jdbc:mysql://localhost:3306/test                                       | https://mvnrepository.com/artifact/mysql/mysql-connector-java                                                                 |
| teradata          | com.teradata.jdbc.TeraDriver                        | jdbc:teradata://localhost/DBS_PORT=1025,DATABASE=test                  | https://mvnrepository.com/artifact/com.teradata.jdbc/terajdbc                                                                 |
| Snowflake         | net.snowflake.client.jdbc.SnowflakeDriver           | jdbc&#58;snowflake://&lt;account_name&gt;.snowflakecomputing.com        | https://mvnrepository.com/artifact/net.snowflake/snowflake-jdbc                                                              |
| Redshift          | com.amazon.redshift.jdbc42.Driver                   | jdbc:redshift://localhost:5439/testdb?defaultRowFetchSize=1000         | https://mvnrepository.com/artifact/com.amazon.redshift/redshift-jdbc42                                                        |
| Vertica           | com.vertica.jdbc.Driver                             | jdbc:vertica://localhost:5433                                          | https://repo1.maven.org/maven2/com/vertica/jdbc/vertica-jdbc/12.0.3-0/vertica-jdbc-12.0.3-0.jar                               |
| kingbase          | com.kingbase8.Driver                                | jdbc:kingbase8://localhost:54321/db_test                               | https://repo1.maven.org/maven2/cn/com/kingbase/kingbase8/8.6.0/kingbase8-8.6.0.jar                                            |
| oceanbase         | com.oceanbase.jdbc.Driver                           | jdbc:oceanbase://localhost:2881                                        | https://repo1.maven.org/maven2/com/oceanbase/oceanbase-client/2.4.12/oceanbase-client-2.4.12.jar                              |
| hive              | org.apache.hive.jdbc.HiveDriver                     | jdbc:hive2://localhost:10000                                           | https://repo1.maven.org/maven2/org/apache/hive/hive-jdbc/3.1.3/hive-jdbc-3.1.3-standalone.jar                                 |
| xugu              | com.xugu.cloudjdbc.Driver                           | jdbc:xugu://localhost:5138                                             | https://repo1.maven.org/maven2/com/xugudb/xugu-jdbc/12.2.0/xugu-jdbc-12.2.0.jar                                               |
| InterSystems IRIS | com.intersystems.jdbc.IRISDriver                    | jdbc:IRIS://localhost:1972/%SYS                                        | https://repo1.maven.org/maven2/com/intersystems/intersystems-jdbc/3.10.3/intersystems-jdbc-3.10.3.jar                         |
| opengauss         | org.opengauss.Driver                                | jdbc:opengauss://localhost:5432/postgres                               | https://repo1.maven.org/maven2/org/opengauss/opengauss-jdbc/5.1.0-og/opengauss-jdbc-5.1.0-og.jar                              |
| Highgo            | com.highgo.jdbc.Driver                              | jdbc:highgo://localhost:5866/highgo                                    | https://repo1.maven.org/maven2/com/highgo/HgdbJdbc/6.2.3/HgdbJdbc-6.2.3.jar                                                   |
| Presto            | com.facebook.presto.jdbc.PrestoDriver               | jdbc:presto://localhost:8080/presto                                    | https://repo1.maven.org/maven2/com/facebook/presto/presto-jdbc/0.279/presto-jdbc-0.279.jar                                    |
| Trino             | io.trino.jdbc.TrinoDriver                           | jdbc:trino://localhost:8080/trino                                      | https://repo1.maven.org/maven2/io/trino/trino-jdbc/460/trino-jdbc-460.jar                                                     |
| YashanDB          | com.yashandb.jdbc.Driver                            | jdbc:yasdb://localhost:1688/SYS                                        |  https://repo1.maven.org/maven2/com/yashandb/yashandb-jdbc/1.10.7/yashandb-jdbc-1.10.7.jar                                    |

## 常用模式

### 自定义查询

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:mysql://mysql.example.com:3306/sales"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    query = "SELECT id, customer_name, amount FROM orders WHERE status = 'PAID'"
  }
}

sink {
  Console {}
}
```

### Oracle BLOB 读取为 STRING

需要把 Oracle BLOB 暴露为 SeaTunnel STRING 时，可以设置 `handle_blob_as_string = true`，例如后续需要写入 Doris 的场景。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Jdbc {
    driver = oracle.jdbc.driver.OracleDriver
    url = "jdbc:oracle:thin:@oracle.example.com:1521/SERVICE_NAME"
    username = "seatunnel_reader"
    password = "change_me"
    query = "SELECT ID, NAME, CONTENT_BLOB FROM MY_TABLE"
    handle_blob_as_string = true  # 为 Oracle 启用 BLOB 到字符串转换
  }
}

sink {
  Console {}
}
```

### 按列并行执行自定义 query

```hocon
env {
  parallelism = 10
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:mysql://mysql.example.com:3306/sales?serverTimezone=UTC"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    query = "SELECT id, customer_name, amount FROM orders"
    partition_column = "id"
    partition_num = 10
  }
}

sink {
  Console {}
}
```

### 显式配置分区边界

只有上下界能够覆盖完整源数据范围时才应设置边界。SeaTunnel 不会读取配置区间之外的值。

```hocon
env {
  parallelism = 10
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:mysql://mysql.example.com:3306/sales?serverTimezone=UTC"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    query = "SELECT id, customer_name, amount FROM orders"
    partition_column = "id"
    partition_lower_bound = 1
    partition_upper_bound = 500
    partition_num = 10
  }
}

sink {
  Console {}
}
```

### 通过主键或唯一索引动态分片

本示例只配置 `table_path`，没有同时配置顶层 `query + partition_column`，因此使用动态分片。建议先使用默认分片参数，再根据源库负载和任务吞吐实测结果调整 `split.size`。

```hocon
env {
  parallelism = 10
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:mysql://mysql.example.com:3306/sales?serverTimezone=UTC"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    table_path = "sales.orders"
    split.size = 10000
  }
}

sink {
  Console {}
}
```

### 读取多张表

不同表需要不同 query 或匹配规则时使用 `table_list`：

```hocon
env {
  parallelism = 4
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:mysql://mysql.example.com:3306/sales?serverTimezone=UTC"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "seatunnel_reader"
    password = "change_me"

    table_list = [
      {
        table_path = "sales.orders"
      },
      {
        table_path = "sales.customers"
        query = "SELECT id, name FROM customers WHERE id > 100"
      },
      {
        table_path = "sales.archive_\\d+"
        use_regex = true
      }
    ]
  }
}

sink {
  Console {}
}
```

### 使用显式分区列和分区查询读取

使用 `partition_column` 配合 `query` 可以将单表读取拆分为多个并行分片。`partition_lower_bound` 和 `partition_upper_bound` 是可选的；如果不配置，读取开始前会先执行一条 `MIN`/`MAX` 探测查询。

```hocon
env {
  parallelism = 4
  job.mode = "BATCH"
}

source {
  Jdbc {
    url = "jdbc:postgresql://postgresql.example.com:5432/sales?loggerLevel=OFF"
    driver = "org.postgresql.Driver"
    username = "seatunnel_reader"
    password = "change_me"
    query = """select gid, uuid_col, text_col, varchar_col, char_one_col, char_col, boolean_col, smallint_col, integer_col,
                      bigint_col, decimal_col, numeric_col, real_col, double_precision_col, smallserial_col, serial_col,
                      bigserial_col, date_col, timestamp_col, timestamp_tz_col, bpchar_col, age, name from pg_e2e_source_table"""
    partition_column = "gid"
    partition_num = 4
  }
}

sink {
  Jdbc {
    url = "jdbc:postgresql://postgresql.example.com:5432/sales?loggerLevel=OFF&stringtype=unspecified"
    driver = "org.postgresql.Driver"
    username = "writer"
    password = "change_me"
    generate_sink_sql = true
    database = "sales"
    table = "public.pg_e2e_sink_table"
    primary_keys = ["gid"]
  }
}
```

### Ingres

Ingres 支持以 Source 读取为目标，真实服务器验证仍待完成。使用 `jdbc:ingres:` 的 Sink 也会选中该共享方言，但 Sink 执行和 `${schema_name}` 目标路由尚未验证，不能据此认定已支持 Ingres Sink。

`owner.table` 应使用实际存储的大小写，`field_ide` 仅修改列名。生成 Sink SQL 时，`database` 不加入表标识符：数据库由 JDBC URL 选择，`table = "owner.table"` 提供 owner。当 `generate_sink_sql = true` 时，`database` 仍为必填配置。

已有作业可设置 `dialect = "Generic"`，在迁移期间保留旧方言行为。详见[不兼容变更](../../introduction/concepts/incompatible-changes.md#dev)。

JDBC Source 会为以 `jdbc:ingres:` 开头的 URL 选择 Ingres 方言。驱动类为
`com.ingres.jdbc.IngresDriver`，需要按照适用许可自行从 Actian 获取 `iijdbc.jar`；
SeaTunnel 不随附此驱动。请按照上文对应引擎的说明安装驱动。

```hocon
source {
  Jdbc {
    url = "jdbc:ingres://ingres.example.com:II7/sales"
    driver = "com.ingres.jdbc.IngresDriver"
    username = "seatunnel_reader"
    password = "change_me"
    table_path = "sales_owner.orders"
  }
}
```

请为 `table_path` 使用 `owner.table` 格式，将 JDBC 元数据查询限定到目标所有者。
多个所有者存在同名表时，仅填写表名可能产生有歧义的元数据。
数据库由 JDBC URL 指定。请在 `table_path` 中填写实际标识符名称，不要添加 SQL 引号；
生成的 SQL 会分别为所有者和表名添加双引号，并保留大小写。
如果名称本身包含点号，请使用带有显式 SQL 引用的自定义 `query`，而不是 `table_path`。


#### 类型映射

Ingres Source 复用 GenericTypeMapper 和 GenericTypeConverter，依据驱动报告的 JDBC 类型码转换，而非直接根据 Ingres 原生类型名转换。下表描述代码实现，不代表已经过真实服务器和驱动验证的兼容性矩阵。

| 驱动报告的 JDBC 类型 | SeaTunnel 类型 |
| --- | --- |
| BOOLEAN; BIT 长度 <= 1 或未指定 | BOOLEAN |
| BIT 长度 > 1 | BYTES |
| TINYINT / SMALLINT / INTEGER / BIGINT | TINYINT / SMALLINT / INT / BIGINT |
| REAL / FLOAT | FLOAT |
| DOUBLE | DOUBLE |
| NUMERIC | DECIMAL(p,s); DECIMAL(38,18) 精度缺失或非正数时使用 |
| DECIMAL | DECIMAL(p,s), 缺失标度按 0 处理; DECIMAL(38,18) p > 38 时使用 |
| CHAR, VARCHAR, LONGVARCHAR, NCHAR, NVARCHAR, LONGNVARCHAR, CLOB, NCLOB, DATALINK, SQLXML | STRING |
| BINARY, VARBINARY, LONGVARBINARY, BLOB | BYTES |
| DATE / TIME / TIMESTAMP | DATE / TIME / TIMESTAMP |
| NULL | NULL |

INGRESDATE、MONEY 和 interval 没有专用映射，其驱动元数据及运行行为尚未验证。表中未列出的 JDBC 类型（包括带时区的时间类型）在该转换器中没有映射。DECIMAL 要求精度为正数。此表仅描述 Source 转换，不代表已验证 Sink 执行或自动建表。

此方言复用通用 JDBC 类型映射和行转换，仅覆盖标准 JDBC 类型，未覆盖 `INGRESDATE`、
`MONEY` 和 interval 等 Ingres 专有类型。由于尚未实现 Ingres 字符串哈希或范围分片，
字符串键使用单个分片。此方言不添加 catalog、建表能力、CDC 或原生 upsert SQL。

`connector-jdbc-e2e-part-7` 中的 `JdbcIngresIT` 是需要手动启用的测试，要求提供已获许可的
Ingres 实例和自行获取的驱动。验证步骤见该模块的 `JdbcIngresIT`；
仅通过离线方言测试并不能证明特定服务端与驱动版本的兼容性。

## 故障排查

### 找不到 JDBC 驱动类

确认每个执行节点的引擎对应目录中都有驱动 JAR，配置的 `driver` 类真实存在于该 JAR，并且添加 JAR 后已经重启受影响的进程。

### SQL 客户端能连接，但 SeaTunnel 连接失败

主机名必须能从 SeaTunnel 进程所在环境访问，而不只是能从个人电脑访问。检查网络路由、防火墙、TLS、账号、数据库名和 `connection_check_timeout_sec`，不要直接使用未替换的示例主机名。

### 无法发现表或字段

检查数据库对应的 `table_path` 格式、标识符大小写，以及账号是否具有元数据和 `SELECT` 权限。使用自定义 query 时，先在数据库客户端中用同一账号执行完全相同的 SQL。

### 提高 parallelism 后 Reader 数量没有增加

使用动态分片时，确认表存在受支持的 NOT NULL 主键或唯一索引列，或者显式配置不含 NULL 值的 `partition_column`。要让顶层 `query` 使用旧版 fixed splitter，需要同时配置 `partition_column` 和合适的 `partition_num`。没有安全分片键的表会有意使用单个 split 读取。

### 配置分区边界后出现漏数

`partition_lower_bound` 和 `partition_upper_bound` 定义 SeaTunnel 实际读取的数据范围，并不只是性能提示。可以删除它们，让 SeaTunnel 自动发现边界；也可以修正边界，确保覆盖所有需要读取的行。

## 变更日志

<ChangeLog />
