---
sidebar_position: 3
title: 配置与 Option 系统
---

# 配置与 Option 系统

SeaTunnel 的配置系统并不只是简单的键值对集合。它同时服务于 Connector 开发者、运行时校验，以及 REST API 和 Web UI 这样的运维工具。

本页从架构层面解释这套系统。若你更关心配置语法和直接可运行的样例，请继续阅读 [配置文件简介](../introduction/concepts/config.md)。

## 为什么这一层很重要

这套配置系统同时解决了三类问题：

- Connector 开发者需要一种类型安全的方式来定义参数
- 运行时需要在任务启动前校验配置是否合法
- 工具侧需要结构化元数据来渲染表单和解释参数依赖关系

SeaTunnel 通过以下几个核心构件把这三件事连接起来：

- `Option`
- `OptionRule`
- `ReadonlyConfig`
- 运行时校验与 REST 元数据暴露

## 核心组成

### `Option`

`Option` 用于定义单个配置项，通常包含：

- key
- type
- 默认值（如适用）
- 描述

它是 SeaTunnel 配置契约中最小、最基础的单元。

在 Connector 选项类中的典型用法：

```java
public static final Option<Integer> PORT =
        Options.key("port")
                .intType()
                .defaultValue(3306)
                .withDescription("Database server port");

public static final Option<String> HOST =
        Options.key("host")
                .stringType()
                .noDefaultValue()
                .withDescription("Database server hostname");

public static final Option<List<String>> TABLES =
        Options.key("tables")
                .listType()
                .noDefaultValue()
                .withDescription("List of tables to read");
```

`Options.key(...)` 构建器支持以下类型方法：

| 方法 | Java 类型 |
|------|-----------|
| `stringType()` | `String` |
| `intType()` | `Integer` |
| `longType()` | `Long` |
| `doubleType()` | `Double` |
| `floatType()` | `Float` |
| `booleanType()` | `Boolean` |
| `listType()` | `List<String>` |
| `listType(Class<T>)` | `List<T>` |
| `mapType()` | `Map<String, String>` |
| `enumType(Class<E>)` | `Enum` 子类 |
| `singleChoice(Class<T>, List<T>)` | 单选，限定允许值列表 |
| `type(new TypeReference<T>() {})` | 任意自定义类型 |

### `OptionRule`

`OptionRule` 用于表达多个配置项之间的组合规则，例如：

- 必填项
- 互斥项
- 成组项
- 条件项

这也是 SeaTunnel 能够表达复杂连接器配置约束，而不仅仅是平铺参数列表的关键。

Connector 的 Factory 通过 `optionRule()` 方法暴露其规则：

```java
@Override
public OptionRule optionRule() {
    return OptionRule.builder()
            .required(HOST, PORT)                              // 必填项
            .exclusive(USERNAME, BEARER_TOKEN)                 // 互斥：只能设置其一
            .bundled(USERNAME, PASSWORD)                       // 成组：全部设置或全部不设
            .conditional(MODE, WriteMode.UPSERT, UPSERT_KEY)  // 条件：当 MODE == UPSERT 时必填
            .optional(BATCH_SIZE, RETRY_COUNT)                 // 可选项
            .build();
}
```

### 值约束（`Condition`）

除了结构性规则（必填、互斥等），配置项还可以携带**值级别约束**，运行时会在作业启动前进行校验。`Condition` API 提供了一种流式方式，在 `OptionRule.builder()` 中附加这些约束。具体用法参见下方 [OptionRule 使用模式指南](#optionrule-使用模式指南)。

可用的操作符（均通过 `Conditions` 工厂类调用）：

| 类别 | 方法 | 说明 |
|------|------|------|
| 相等性 | `Condition.of(option, value)` | 值 == 期望值（兼容旧 API） |
| 相等性 | `Condition.of(option, NOT_EQUAL, value)` | 值 != 期望值 |
| 数值 | `greaterThan(option, threshold)` | 值 > 阈值 |
| 数值 | `greaterOrEqual(option, threshold)` | 值 >= 阈值 |
| 数值 | `lessThan(option, threshold)` | 值 < 阈值 |
| 数值 | `lessOrEqual(option, threshold)` | 值 <= 阈值 |
| 字符串 | `notBlank(option)` | 字符串非空且不全为空白字符 |
| 字符串 | `startsWith(option, prefix)` | 字符串以指定前缀开头 |
| 字符串 | `contains(option, substring)` | 字符串包含指定子串 |
| 字符串 | `matches(option, regex)` | 字符串匹配正则表达式 |
| 字符串 | `upperCase(option)` | 字符串全部大写 |
| 字符串 | `lowerCase(option)` | 字符串全部小写 |
| 集合 | `notEmpty(option)` | 集合非空 |
| 集合 | `unique(option)` | 集合元素无重复 |
| Map | `mapNotEmpty(option)` | Map 非空 |
| Map | `mapContainsKey(option, key)` | Map 包含指定 key |
| Map | `mapContainsKeys(option, key1, key2, ...)` | Map 同时包含所有指定 key |
| 跨字段 | `lessThanField(option, other)` | 值 < 另一个配置项的值 |
| 跨字段 | `lessOrEqualField(option, other)` | 值 <= 另一个配置项的值 |
| 跨字段 | `greaterThanField(option, other)` | 值 > 另一个配置项的值 |
| 跨字段 | `greaterOrEqualField(option, other)` | 值 >= 另一个配置项的值 |
| 扩展 | `Conditions.extension(option, ext)` | 委托给 `ConditionExtension<T>` 实现类执行自定义校验 |

:::tip
多个条件可以通过 `.and(...)` 或 `.or(...)` 链式组合成复合约束。AND 优先级高于 OR，因此 `A.or(B).and(C)` 等价于 `A || (B && C)`。
:::

### `ReadonlyConfig`

`ReadonlyConfig` 是运行时读取参数的统一容器。配置经过解析与校验后，Connector 和 Transform 会从这里以稳定、类型化的方式获取最终值。

```java
@Override
public void prepare(Config pluginConfig) {
    ReadonlyConfig config = ReadonlyConfig.fromConfig(pluginConfig);
    String host = config.get(HOST);     // 类型化访问，不会返回原始 Object
    int port = config.get(PORT);        // 未设置时自动应用默认值
}
```

## 在数据处理时读取提交的任务配置

在 Zeta、Flink 和 Spark 上，Source、Transform 和 Sink 插件可以重写
`SeaTunnelJobAware.setRuntimeJobConfig`。引擎在构建执行计划时调用这个方法。
插件将视图保存在非 transient 字段中，创建和恢复 Reader 或 Writer 时传给实际处理对象。
下面的 Transform 示例根据记录里的表名查找路由规则。

```java
private RuntimeJobConfig submitted;

@Override
public void setRuntimeJobConfig(RuntimeJobConfig config) {
    this.submitted = config;
}

private Object routeFor(String table) {
    RuntimeJobConfig route = submitted.get("env").get("custom_parameters").get(table);
    return route.isMissing() ? "default" : route.scalar();
}
```

使用 `org.apache.seatunnel.api.configuration.RuntimeJobConfig`。每次 `get(String)`
读取一个字面键，键中的点号不拆分。数组用从零开始的 `get(int)`。
`keys()` 可枚举对象的键，`size()` 返回元素数量。缺失键或超出范围的非负下标返回
Missing 节点。显式空值满足 `isNull() == true`。`scalar()` 返回解析后的字符串、数值、
布尔值或 null，对容器和缺失节点抛出异常。选项的默认值及类型转换仍由原插件处理。

完整视图取自各入口按原有逻辑处理变量和解密后的提交配置，早于元数据服务替换和后续 CLI
作业名覆盖。例如，视图中的 Metalake 占位符可能与工厂实际使用的值不同。
同一作业中的插件可读到其他连接器的凭据。只加载可信插件，保护部署数据，
禁止将敏感字段写入诊断信息、数据行或检查点状态。

持有视图会增加插件的部署大小。运行中只读本地内存，数据行不附加配置。
同一次执行重试沿用已部署的配置。运行时修改文件不会热更新。
应等待旧执行确实停止，再使用相应的恢复参数和新配置提交。新计划实际运行时配置才生效。
旧任务仍在运行时，重复提交可能返回成功但未启动新计划。状态兼容要求保持不变。

## 校验流程

从整体上看，配置会沿着下面的链路在系统内流动：

1. 插件定义 `Option` 与 `OptionRule`（包括值约束）。
2. 用户编写 HOCON、JSON 或 SQL 配置。
3. SeaTunnel 解析配置。
4. `ConfigValidator` 先检查结构性规则（必填、互斥、成组、条件），再将每个 `Condition` 委托给 `ConditionEvaluators` 执行值约束校验。
5. 运行时通过 `ReadonlyConfig` 获取已解析参数。
6. 同一套元数据还可以通过 REST 暴露给 UI 或自动化系统。

校验失败时，`OptionValidationException` 会被抛出，携带结构化的错误消息。详见下方 [校验错误消息](#校验错误消息) 章节。

## 校验错误消息

选项校验错误以 `OptionValidationException` 抛出，它是 `SeaTunnelRuntimeException` 的子类，携带错误码 `API-02`。消息始终以下列前缀开头：

```
ErrorCode:[API-02], ErrorDescription:[Option item validate failed]
```

选项值与结构校验（必填、成组、互斥、条件、值约束）的错误统一聚合为编号列表。每条记录使用一致的三行格式，带 `type` 标签（`required` / `bundled` / `exclusive` / `conditional` / `value`）以便识别分类。结构性错误排在前面，若某个必填项缺失，其值约束会自动跳过以避免冗余。

```
ErrorCode:[API-02], ErrorDescription:[Option item validate failed] -
Option validation failed (4 errors):
  [1] option: 'host'
      type: required
      constraint: required option is not configured
  [2] options: 'username', 'password'
      type: bundled
      constraint: bundled options must be present or absent together (present: ['username'], absent: ['password'])
  [3] option: port
      type: value
      constraint: 'port' >= 1
  [4] option: start_ts
      type: value
      constraint: 'start_ts' < 'end_ts'
```

## OptionRule 使用模式指南

在 `optionRule()` 中声明的校验逻辑会在作业提交时执行，产出统一格式的错误消息，且自动暴露给 REST API 和 Web UI。如果把校验写在 Config 构造器或 Writer/Reader 中，失败时机会推迟到任务调度之后，工具侧也无法感知这些约束。

以下按常见场景列出推荐的声明式写法，均在 `OptionRule.builder()` 中使用。

速查表：

| 场景 | 推荐 API |
|------|----------|
| 始终必填字段 | `.required(opt...)` |
| 多选一（且仅一个） | `.exclusive(opt...)` |
| 成组全有或全无 | `.bundled(opt...)` |
| 条件触发的必填字段 | `.conditional(trigger, value, requiredOpt...)` |
| 条件触发的值校验 | `.conditional(trigger, value, condition...)` |
| 可选字段（提供时校验） | `.optional(opt, condition...)` |
| 跨字段比较 | `Conditions.lessThanField/greaterThanField(...)` |
| 自定义 / 结构化校验 | `Conditions.extension(opt, ext)` |

### 必填字段

某些字段必须配置，缺少时作业在提交阶段即被拒绝。

```java
.required(HOST, PORT, DATABASE)
```

### 互斥选项

多个选项中只能选择一个，同时配置会报错。

```java
.exclusive(TOPIC, TOPIC_PATTERN)
```

### 成组选项

一组选项要么全部配置，要么全部留空。

```java
.bundled(USERNAME, PASSWORD)
```

### 条件必填（枚举驱动）

当某个枚举字段取特定值时，另一些字段才变为必填。方法签名为：

```
.conditional(触发字段, 触发值, 必填字段...)
```

含义：当用户把「触发字段」设为「触发值」时，后面列出的字段自动变为必填。

```java
// 当 START_MODE = TIMESTAMP 时，必须提供 START_MODE_TIMESTAMP
.conditional(START_MODE, StartMode.TIMESTAMP, START_MODE_TIMESTAMP)
// 当 START_MODE = SPECIFIC_OFFSETS 时，必须提供 START_MODE_OFFSETS
.conditional(START_MODE, StartMode.SPECIFIC_OFFSETS, START_MODE_OFFSETS)
```

### 条件必填（布尔驱动）

与枚举驱动相同，只是触发值是布尔值。

```java
// 当 IS_EXACTLY_ONCE = true 时，XA_DATA_SOURCE_CLASS 和 TRANSACTION_TIMEOUT 变为必填
.conditional(IS_EXACTLY_ONCE, true, XA_DATA_SOURCE_CLASS, TRANSACTION_TIMEOUT)
// 当 IS_EXACTLY_ONCE = false 时，MAX_RETRIES 变为必填
.conditional(IS_EXACTLY_ONCE, false, MAX_RETRIES)
```

### 数值范围

端口号、batch size、比率等数值字段通常有合法范围。

```java
.required(PORT,
        Conditions.greaterOrEqual(PORT, 1)
                .and(Conditions.lessOrEqual(PORT, 65535)))
```

### 字符串格式与内容

字段不能为空白、标识符必须全大写、或需要匹配特定格式。

```java
.required(HOST, Conditions.notBlank(HOST))
.required(DATABASE, Conditions.upperCase(DATABASE))
.required(ENDPOINT, Conditions.matches(ENDPOINT, "^[^:]+:\\d+$"))
```

### 跨字段比较

一个字段的值必须小于或大于另一个字段。

```java
.required(START_TS, END_TS,
        Conditions.lessThanField(START_TS, END_TS))
```

### 集合约束

列表不能为空，或元素不能重复。

```java
.required(TABLES,
        Conditions.notEmpty(TABLES)
                .and(Conditions.unique(TABLES)))
```

### Map 约束

Map 必须非空：

```java
.required(PROPERTIES, Conditions.mapNotEmpty(PROPERTIES))
```

Map 必须包含指定 key：

```java
.required(KAFKA_CONFIG, Conditions.mapContainsKey(KAFKA_CONFIG, "bootstrap.servers"))
```

Map 必须同时包含多个 key：

```java
.required(JDBC_PROPS, Conditions.mapContainsKeys(JDBC_PROPS, "url", "driver", "user"))
```

### AND 复合约束

多个条件通过 `.and(...)` 组合，所有条件必须同时满足。

```java
.required(RATIO,
        Conditions.greaterThan(RATIO, 0.0)
                .and(Conditions.lessOrEqual(RATIO, 1.0)))
```

### OR 链 — 至少一个分支通过

当用户可以通过满足多个选项中的任意一个来通过约束时，使用 `.or(...)`。只要有一个分支成功，整个约束即通过。

```java
// HOST 或 ENDPOINT 至少有一个非空
.optional(HOST, Conditions.notBlank(HOST).or(Conditions.notBlank(ENDPOINT)))
.optional(ENDPOINT)
```

### 混合 AND / OR 链

AND 优先级高于 OR，因此 `A.or(B.and(C))` 等价于 `A || (B && C)`。适用于一个简单条件作为更严格复合检查的备选。

```java
// HOST 非空即可，或者 PORT 在 [1, 65535] 范围内
.optional(HOST,
        Conditions.notBlank(HOST)
                .or(Conditions.greaterOrEqual(PORT, 1)
                        .and(Conditions.lessOrEqual(PORT, 65535))))
.optional(PORT)
```

### 条件必填与条件值约束（区别很重要）

:::tip

这两种写法外观接近，但语义不同：

- `conditional(trigger, value, option...)`：把字段声明为条件必填。
- `conditional(trigger, value, condition...)`：只做条件值校验；若目标字段缺失，不会因此报“缺失必填”。

:::

```java
// A) 条件必填
.conditional(START_MODE, StartMode.TIMESTAMP, START_TIMESTAMP)

// B) 条件值校验（不等价于必填）
.conditional(START_MODE, StartMode.TIMESTAMP,
        Conditions.greaterThan(START_TIMESTAMP, 0L))

// C) 同时要求“必填 + 值约束”（A + B 组合）
.conditional(START_MODE, StartMode.TIMESTAMP, START_TIMESTAMP)
.conditional(START_MODE, StartMode.TIMESTAMP,
        Conditions.greaterThan(START_TIMESTAMP, 0L))
```

### 可选项 + 值约束

可选字段在用户提供时必须满足约束；若字段缺失则跳过校验。

```java
.optional(BATCH_SIZE,
        Conditions.greaterOrEqual(BATCH_SIZE, 1)
                .and(Conditions.lessOrEqual(BATCH_SIZE, 10000)))
```

### 可选跨字段约束

两个可选字段同时提供时，它们的值必须满足跨字段规则。若任一字段缺失则跳过校验。

```java
.optional(START_TS, END_TS,
        Conditions.lessThanField(START_TS, END_TS))
```

### 自定义校验（Extension 扩展算子）

当内置算子无法满足需求时 — 例如校验 `List<Map>` 内部结构，或对嵌套配置做跨 key 约束 — 使用 `EXTENSION` 算子。

实现 `ConditionExtension<T>` 接口，通过 `Conditions.extension(option, ext)` 接入。扩展算子复用与内置算子完全相同的 `valueConstraints` 管线，支持 `.and()` / `.or()` 链式组合，适用于 `required`、`optional`、`conditional` 等所有规则类型。

条件的相等性和哈希计算包含扩展校验器的 `equals` 和 `hashCode`，链中的扩展条件也遵循这一规则。构建等价规则时可复用同一个扩展实例；不同实例默认视为不同，除非扩展实现自行定义了基于值的相等性。

匿名内部类写法：

```java
.optional(API_KEY_ENCODED, Conditions.extension(API_KEY_ENCODED,
        new ConditionExtension<String>() {
            @Override
            public String description() {
                return "must be Base64-encoded 'id:api_key'";
            }

            @Override
            public boolean evaluate(ReadonlyConfig cfg, String v)
                    throws OptionValidationException {
                try {
                    return new String(Base64.getDecoder().decode(v)).contains(":");
                } catch (IllegalArgumentException e) {
                    return false;
                }
            }
        }))
```

静态内部类写法（适合复杂类型）：

```java
static class TableConfigsValidator
        implements ConditionExtension<List<Map<String, Object>>> {
    @Override
    public String description() {
        return "each entry must contain a non-empty 'table_name', and all table names must be unique";
    }

    @Override
    public boolean evaluate(ReadonlyConfig config, List<Map<String, Object>> value) throws OptionValidationException {
        if (value.isEmpty()) {
            return false;
        }
        Set<String> seen = new HashSet<>();
        for (Map<String, Object> entry : value) {
            Object name = entry.get("table_name");
            if (!(name instanceof String) || ((String) name).isEmpty()) {
                return false;
            }
            if (!seen.add((String) name)) {
                return false;
            }
        }
        return true;
    }
}

.exclusive(TABLE_CONFIGS, SCHEMA)
.optional(TABLE_CONFIGS,
        Conditions.extension(TABLE_CONFIGS, new TableConfigsValidator()))
```

:::caution
`ConditionExtension.evaluate()` 仅在作业提交校验时执行，REST 元数据查询只序列化 `description()`，不会调用 `evaluate()`。实现时应避免 I/O 操作（如数据库连接、HTTP 请求、文件读写），只做结构和值校验。
:::

## 为什么这对运维也重要

这套设计也是 `option-rules` REST 接口能够成立的原因。运维平台或 UI 可以通过运行时元数据动态获知：

- 哪些字段是必填的
- 哪些字段受条件约束
- 有哪些值约束（数值范围、字符串模式、跨字段规则）
- 当前服务端实际安装 Connector 的默认值和规则

因此，配置与 Option 系统不仅是开发者能力，也是运维能力的一部分。

### 导出连接器元数据

在已安装 FakeSource 连接器的 SeaTunnel 发行包目录下，可运行以下命令打印该连接器的选项规则。

```shell
bin/seatunnel-metadata-export.sh -pt source -p FakeSource --stdout
```

`connectors[]` 中每一项对应一个插件。条件必填项的触发条件位于 `required[].conditionTree`，嵌套规则的触发条件位于 `conditionRules[].expressionTree`。这两类树都通过表达式节点上的 `operator` 和 `next` 遍历。对于 `valueConstraints[].conditionTree`，则沿条件节点本身的同名字段遍历。

## 推荐继续阅读

- 面向用户的配置语法： [配置文件简介](../introduction/concepts/config.md)
- 引擎环境参数： [JobEnvConfig](../introduction/configuration/JobEnvConfig.md)
- SQL 作业配置： [SQL 配置](../introduction/configuration/sql-config.md)
- 运行时元数据暴露： [RESTful API V2](../engines/zeta/rest-api-v2.md)
