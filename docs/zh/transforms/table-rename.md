# 表重命名

> TableRename：按规则重命名输出表名

## 描述

TableRename 转换插件用于重命名表名。

## 选项

|          参数           | 类型   | 必选 | 默认值 | 说明                                                                                                    |
|:-----------------------:|--------|------|--------|---------------------------------------------------------------------------------------------------------|
|      convert_case       | enum   | 否   |        | 字母大小写转换类型，可选 `UPPER`、`LOWER`                                                               |
|         prefix          | string | 否   |        | 追加到表名前的前缀                                                                                      |
|         suffix          | string | 否   |        | 追加到表名后的后缀                                                                                      |
| replacements_with_regex | array  | 否   |        | 正则替换规则数组，元素为包含 `replace_from`、`replace_to` 的映射，用于批量替换表名                      |
|    table_match_regex    | string | 否   | `.*`  | 与上游表路径进行匹配的正则表达式，转换级别规则只应用于匹配的表 |
|     table_transform     | array  | 否   | []     | 针对单表的规则，参见 [多表转换](transform-multi-table.md)。 |
|     rule_match_mode     | string | 否   | `FIRST_MATCH` | 当多个 `table_transform` 条目的 `table_path` 相同时，决定它们的匹配方式。 |

TableRename 在应用 `convert_case` 之前，用 `replace_from` 匹配原始表名。如果多条规则匹配同一表名，最后一条匹配规则生效，替换该规则匹配的所有内容。替换文本保留配置中的大小写。

例如，设置 `convert_case = "UPPER"`、`replace_from = "_id$"` 和 `replace_to = "_key"` 后，`straße_id` 变为 `STRASSE_key`。即使 `ß` 转换为 `SS` 后占了两个字符，替换的仍是原来的 `_id` 后缀。

## 示例

### 将表名转为大写

```

env {
    parallelism = 1
    job.mode = "STREAMING"
}

source {
    MySQL-CDC {
        plugin_output = "customers_mysql_cdc"
        
        username = "root"
        password = "123456"
        table-names = ["source.user_shop", "source.user_order"]
        url = "jdbc:mysql://localhost:3306/source"
    }
}

transform {
  TableRename {
    plugin_input = "customers_mysql_cdc"
    plugin_output = "trans_result"
    
    convert_case = "UPPER"
    prefix = "CDC_"
    suffix = "_TABLE"
    replacements_with_regex = [
      {
        replace_from = "user"
        replace_to = "U"
      }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "trans_result"
    
    driver="oracle.jdbc.OracleDriver"
    url="jdbc:oracle:thin:@oracle-host:1521/ORCLCDB"
    user="myuser"
    password="mypwd"
    
    generate_sink_sql = true
    database = "ORCLCDB"
    table = "${database_name}.${table_name}"
    primary_keys = ["${primary_key}"]
    
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### 将表名转为小写

```
env {
    parallelism = 1
    job.mode = "STREAMING"
}

source {
  Oracle-CDC {
    plugin_output = "customers_oracle_cdc"
    
    url = "jdbc:oracle:thin:@localhost:1521/ORCLCDB"
    username = "dbzuser"
    password = "dbz"
    database-names = ["ORCLCDB"]
    schema-names = ["DEBEZIUM"]
    table-names = ["SOURCE.USER_SHOP", "SOURCE.USER_ORDER"]
  }
}

transform {
  TableRename {
    plugin_input = "customers_oracle_cdc"
    plugin_output = "trans_result"
    
    convert_case = "LOWER"
    prefix = "cdc_"
    suffix = "_table"
    replacements_with_regex = [
      {
        replace_from = "USER"
        replace_to = "u"
      }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "trans_result"
    
    url = "jdbc:mysql://localhost:3306/test"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "st_user_sink"
    password = "mysqlpw"
    
    generate_sink_sql = true
    database = "${schema_name}"
    table = "${table_name}"
    primary_keys = ["${primary_key}"]
    
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```
