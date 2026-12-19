# 字段加解密

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## 描述

FieldEncrypt 使用对称 AES 算法对记录中的字符串字段进行加密或解密。一行输入对应一行输出：配置的字段被替换为 Base64 文本，其余字段原样复制。输出 schema 和表路径与输入完全一致，因此该转换不会新增、删除或调整列顺序。

只有 `string` 列可以处理。配置的列存在于输入 schema 但不是 `string` 类型时，作业提交阶段会以不支持的数据类型错误失败；配置的名称在输入 schema 中不存在时，会以找不到字段的错误失败。`null` 值会被跳过并保持为 `null`。

加密结果不是确定性的。两种算法都会为每个值生成随机初始化向量（IV），并把 IV 放在编码结果的开头，因此同一明文加密两次得到的文本不同。解密时会把 IV 读回，所以本转换产生的密文只需相同的 `key` 和 `algorithm` 即可解密，不需要额外参数。完整性检测与所选算法有关：默认的 `AES_GCM` 在解密时能检测出密钥错误或被篡改的密文并使作业失败；`AES_CBC` 不做完整性校验，被篡改的值可能解密为乱码而不会失败（见 `algorithm` 一节）。

:::caution
`key` 属于作业配置的一部分。配置文件会在环境之间复制，也常出现在日志和作业元数据中，因此应把密钥当作机密材料管理，不要在测试环境复用生产密钥。
:::

## 属性

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
|------|------|----------|--------|------|
| fields | Array&lt;String&gt; | 是 | - | 需要加密或解密的列。列表不能为空，且每个名称都必须是输入 schema 中的 `string` 列。 |
| algorithm | String | 否 | `AES_GCM` | 加密和解密使用的算法，区分大小写，可选值见下文。 |
| key | String | 是 | - | Base64 编码的 AES 密钥，可带 `base64:` 前缀。解码后的密钥长度必须是 16、24 或 32 字节。 |
| mode | String | 否 | `encrypt` | `encrypt` 或 `decrypt`，比较时忽略大小写。 |
| max_field_length | Integer | 否 | `10485760` | 单个输入值的最大长度（UTF-16 代码单元，即 Java `String` 的长度），按 `encrypt` 模式的明文与 `decrypt` 模式的 Base64 文本计，在值被转换前检查。必须大于 0。 |
| table_match_regex | String | 否 | `.*` | 匹配要应用转换级规则的上游表路径。 |
| table_transform | Array&lt;Map&gt; | 否 | `[]` | 通过精确的 `table_path` 为各表指定完整规则。 |
| rule_match_mode | Enum | 否 | `FIRST_MATCH` | 选择第一条匹配的表级规则，或按顺序执行所有匹配的规则。重复路径的行为见下文。 |
| common options | - | 否 | - | `plugin_input`、`plugin_output` 等转换插件通用参数。 |

### fields [Array&lt;String&gt;]

非空的列名列表。每个名称都必须存在于输入 schema 中，并且必须是 `string` 列；转换在创建时就把列表解析为列下标，因此非 `string` 列或未知名称会在作业提交阶段分别以不支持的数据类型错误、找不到字段的错误失败。列表顺序不影响输出，因为每个值都是在原位置被替换。

不要重复填写同一列名。重复的条目会被再次解析为同一个列下标，值会按出现次数重复转换，因此重复的列名会把同一个值加密（或解密）两次。

`null` 值原样传递，输出中仍为 null。

### algorithm [String]

加密和解密使用的对称算法，接受两个值，且比较区分大小写：

| 值 | 算法 | 行为 |
|----|------|------|
| `AES_GCM` | `AES/GCM/NoPadding` | 默认值。认证加密，使用 128 位认证标签，每个值生成随机的 12 字节 IV。 |
| `AES_CBC` | `AES/CBC/PKCS5Padding` | CBC 模式加 PKCS5 填充，每个值生成随机的 16 字节 IV。只提供机密性，不提供完整性校验。 |

推荐使用默认的 `AES_GCM`，因为密钥错误或密文被篡改会在解密时被检测出来。使用 `AES_CBC` 时，密钥错误通常表现为填充错误，但被篡改的数据可能解密成乱码而不是直接失败。编码结果始终是 `Base64(IV || 密文)`，因此用某一种算法加密的值只能用同一种算法解密。

无法识别的值（包括小写的 `aes_gcm`）会在转换处理第一条记录时以不支持加密算法的错误失败。

### key [String]

AES 密钥，使用标准 Base64 编码。`base64:` 前缀只有在位于值的最前面时才会被识别：先剥离前缀，再去掉剩余编码部分首尾的空格。解码后的密钥必须正好是 16、24 或 32 字节，分别对应 AES-128、AES-192 和 AES-256，同一个密钥对两种算法都适用。

密钥为空会在作业提交阶段被拒绝。转换处理第一条记录时才会解析密钥，此时可能产生两类独立的错误：不是合法 Base64 的文本会以编码无效错误失败；是合法 Base64 但解码后长度不是 16、24 或 32 字节的，会以报告实际字节长度的错误失败。两类错误信息都会带出配置的密钥原文，分享错误信息前请先脱敏。

**示例**

- `base64:AAAAAAAAAAAAAAAAAAAAAA==`
- `AAAAAAAAAAAAAAAAAAAAAA==`

两种写法是同一个 16 字节密钥。示例密钥全为 0，仅适合演示；处理真实数据请生成随机密钥。

### mode [String]

`encrypt` 把每个配置字段替换为密文；`decrypt` 把每个配置字段替换为由密文解出的明文。比较时忽略大小写，因此 `ENCRYPT` 和 `Decrypt` 都可以接受，但默认值和文档示例使用小写。

其他取值会在转换处理第一条记录时以 `mode only support encrypt or decrypt` 错误失败。转换只执行一个方向；如果需要先加密再还原，请按下文的往返示例串联两个 FieldEncrypt 转换。

在 `decrypt` 模式下，字段值如果不是合法 Base64，作业会以 SeaTunnel 非法参数错误失败。该诊断只通用地描述受影响的字段，不包含原始值，因此可以安全地出现在日志中。

### max_field_length [Integer]

配置字段单个值的最大长度，按进入转换时的值计算：`encrypt` 模式是明文长度，`decrypt` 模式是 Base64 密文长度。长度按 UTF-16 代码单元（Java `String` 的 length()）计数，而不是字节数；同一段文本编码后的字节数可能不同，因此不要按字节预算来设置该限制。默认值为 `10485760` 个 UTF-16 代码单元。该值必须大于 `0`，这个校验在作业提交阶段对每个显式设置了该选项的规则生效：单表规则、每个 `table_transform` 条目，以及配置了的转换级后备规则。

超过限制的值会立即导致作业失败，错误信息会给出实际长度。限制按字段、按行分别生效，不是整行大小的限制。

### table_match_regex [String]

针对完整上游表路径匹配的 Java 正则表达式，例如 `test.abc` 或 `database.schema.table`。默认值 `.*` 匹配所有表路径。这里匹配的是实际表路径，不是 `plugin_input` 或 `plugin_output` 中的数据集名称。

此选项为转换级规则选择表，不限制显式的 `table_transform` 条目，也不会单独产生规则：未配置转换级规则时，该正则表达式不起作用。

### table_transform [Array&lt;Map&gt;]

表级规则列表，默认为空列表。每个条目必须包含非空白的 `table_path`，并且必须是一条完整规则：`fields` 和 `key` 必填，`algorithm`、`mode` 和 `max_field_length` 可选，省略时使用各自默认值而不是转换级的取值。`table_path` 是精确路径，不是正则表达式。

条目会替代该表的转换级规则，即使该表不匹配 `table_match_regex` 也是如此。因此条目中省略的选项使用文档中的默认值，而不是转换级配置的值。

### rule_match_mode [Enum]

控制多个条目具有相同精确 `table_path` 时的行为：

- 显式设置 `FIRST_MATCH`：按列表顺序使用第一条匹配的条目。
- 显式设置 `ALL_MATCH`：按列表顺序执行所有匹配的条目。前一个条目的输出是后一个条目的输入，因此对本转换而言，两个 encrypt 条目会把同一个值加密两次。

虽然选项的默认值为 `FIRST_MATCH`，但省略此选项时，重复的 `table_path` 会在转换初始化阶段被拒绝。如果确实需要重复路径，请显式设置此选项。路径不重复时，使用默认值即可。

### common options

使用 `plugin_input` 和 `plugin_output` 连接上游和下游插件。通用参数详见[转换插件](common-options/common-options.md)。

## 多表配置

对于每个输入表，按照以下顺序选择有效规则：

1. 根据 `rule_match_mode` 使用匹配的一个或多个 `table_transform` 条目。
2. 否则，如果配置了转换级规则且表路径匹配 `table_match_regex`，使用转换级规则。
3. 否则，原样传递该表的行。

在没有 `table_transform` 条目的单表模式下，转换级规则是必填的。存在条目时，转换级规则作为后备规则是可选的，但必须要么不配置、要么配置完整：转换级只要出现 `fields`、`key`、`algorithm`、`mode` 或 `max_field_length` 中的任意一个，就会被视为已配置后备规则；配置不完整的后备规则（例如存在有效条目时只配置了 `fields`）会在作业提交阶段被拒绝，错误信息为 `The transform level rule must be either absent or complete`，此时作业还没有读取任何数据。既没有匹配条目、也没有适用的转换级规则的表会连同 schema 和值一起原样输出，并且仍然保留在输出中。

`table_transform` 条目通过精确的 `table_path` 选择表，并替代该表的转换级规则；条目会在提交阶段单独校验。通用的匹配规则见[多表转换](transform-multi-table.md)。

## 示例

以下批处理配置使用 FakeSource 和 Console。使用已保存的配置文件运行 `bin/seatunnel.sh --config <文件> -e local` 之前，请确认发行版中已安装这两个连接器。

### 转换级规则

输入：一行数据，`name = "value1"`。输出：同一行，`name` 被替换为 44 个字符的 Base64 密文，因为 6 字节明文会被填充到 16 字节，再与 16 字节的 IV 一起编码。`id` 和 `age` 保持不变。由于 IV 是随机的，每次运行得到的文本都不同。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    row.num = 1
    string.fake.mode = "template"
    string.template = ["value1"]
    schema {
      fields {
        id = "bigint"
        name = "string"
        age = "smallint"
      }
    }
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"
  }
}

sink {
  Console {
    plugin_input = "encrypted"
  }
}
```

### 同一作业内加密再解密

串联两个 FieldEncrypt 转换：第一个加密 `name`，第二个用相同的密钥和算法解密。最终行与源数据完全一致，说明除密钥外，解码所需的信息都保存在编码结果中。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    row.num = 1
    string.fake.mode = "template"
    string.template = ["value1"]
    schema {
      fields {
        id = "bigint"
        name = "string"
      }
    }
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"
  }

  FieldEncrypt {
    plugin_input = "encrypted"
    plugin_output = "restored"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "decrypt"
  }
}

sink {
  Console {
    plugin_input = "restored"
  }
}
```

### 转换级规则配合表级规则

每个输入表各包含一行数据。`test.abc` 的条目同时加密 `name` 和 `address`。`test.xyz` 没有表级条目，但匹配 `table_match_regex`，因此使用转换级规则，只加密 `name`。`test.www` 不匹配该正则表达式，整行原样输出。

| 表 | 被加密的字段 | 保持不变的字段 |
|----|--------------|----------------|
| `test.abc` | `name`、`address` | `id` |
| `test.xyz` | `name` | `id`、`age` |
| `test.www` | 无 | `id`、`name`、`address` |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    plugin_output = "fake"
    parallelism = 1
    tables_configs = [
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.abc"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "address", type = "string" }
          ]
        }
      },
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.xyz"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "age", type = "int" }
          ]
        }
      },
      {
        string.fake.mode = "template"
        string.template = ["value1"]
        row.num = 1
        schema {
          table = "test.www"
          columns = [
            { name = "id", type = "bigint" },
            { name = "name", type = "string" },
            { name = "address", type = "string" }
          ]
        }
      }
    ]
  }
}

transform {
  FieldEncrypt {
    plugin_input = "fake"
    plugin_output = "encrypted"
    table_match_regex = "test[.](abc|xyz)"
    fields = ["name"]
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    algorithm = "AES_CBC"
    mode = "encrypt"

    table_transform = [
      {
        table_path = "test.abc"
        fields = ["name", "address"]
        key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
        algorithm = "AES_CBC"
        mode = "encrypt"
      }
    ]
  }
}

sink {
  Console {
    plugin_input = "encrypted"
  }
}
```
