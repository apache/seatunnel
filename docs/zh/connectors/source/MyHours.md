import ChangeLog from '../changelog/connector-http-myhours.md';

# My Hours

> My Hours 源连接器

## 支持这些引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 描述

用于通过 My Hours REST API 读取数据。连接器会先使用配置的 `email` 和 `password` 登录获取访问令牌，
然后在后续请求中自动携带该令牌。

## 支持的数据源信息

为了使用 My Hours 连接器，需要以下依赖项。
可以通过 install-plugin.sh 或从 Maven 中央存储库下载。

| 数据源 | 支持的版本 | 依赖 |
|--------|-----------|------|
| My Hours | universal | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-http-myhours) |

## 源选项

| 参数名                         | 类型      | 必须 | 默认值 | 描述                                                                                               |
|-------------------------------|---------|------|--------|----------------------------------------------------------------------------------------------------|
| url                           | String  | 是   | -      | My Hours API 请求 URL。                                                                            |
| email                         | String  | 是   | -      | My Hours 登录邮箱。                                                                                |
| password                      | String  | 是   | -      | My Hours 登录密码。                                                                                |
| schema                        | Config  | 否   | -      | 当 `format` 为 `json` 时需要配置。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。 |
| schema.fields                 | Config  | 否   | -      | 上游数据字段。                                                                                      |
| json_field                    | Config  | 否   | -      | 通过 JSONPath 从响应中抽取字段，需要与 `schema` 一起使用。                                           |
| content_field                 | String  | 否   | -      | 在解析 schema 前抽取 JSON 响应中的一部分，例如 `$.store.book.*`。                                  |
| format                        | String  | 否   | text   | 响应格式，支持 `json` 和 `text`。使用 `schema`、`json_field` 或 `content_field` 时请设置为 `json`。 |
| method                        | String  | 否   | GET    | HTTP 请求方法，支持 `GET` 和 `POST`。                                                              |
| headers                       | Map     | 否   | -      | 额外 HTTP 请求头。连接器登录后会自动添加 My Hours `Authorization` 请求头。                         |
| params                        | Map     | 否   | -      | HTTP 查询参数。                                                                                    |
| body                          | String  | 否   | -      | HTTP 请求体。                                                                                      |
| poll_interval_millis          | Int     | 否   | -      | 流模式下请求 HTTP API 的间隔，单位毫秒。                                                            |
| retry                         | Int     | 否   | -      | 请求抛出 `IOException` 时的最大重试次数。                                                           |
| retry_backoff_multiplier_ms   | Int     | 否   | 100    | 重试退避倍数，单位毫秒。                                                                            |
| retry_backoff_max_ms          | Int     | 否   | 10000  | 最大重试退避时间，单位毫秒。                                                                        |
| json_filed_missed_return_null | Boolean | 否   | false  | 配置的 JSON 字段缺失时返回 `null`。                                                                |
| common-options                |         | 否   | -      | 源插件通用参数。                                                                                   |

## 如何创建 My Hours 数据同步作业

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  MyHours {
    url = "https://api2.myhours.com/api/Projects/getAll"
    email = "seatunnel@test.com"
    password = "********"
    method = "GET"
    format = "json"
    schema {
       fields {
         name = string
         archived = boolean
         dateArchived = string
         dateCreated = string
         clientName = string
         budgetAlertPercent = string
         budgetType = int
         totalTimeLogged = double
         budgetValue = double
         totalAmount = double
         totalExpense = double
         laborCost = double
         totalCost = double
         billableTimeLogged = double
         totalBillableAmount = double
         billable = boolean
         roundType = int
         roundInterval = int
         budgetSpentPercentage = double
         budgetTarget = int
         budgetPeriodType = string
         budgetSpent = string
         id = string
       }
    }
  }
}

# 控制台打印读取的数据
sink {
  Console {
    parallelism = 1
  }
}
```

## 参数解释

### format

当您指定格式为 `json` 时，您还应该指定 schema 选项，例如：

上游数据如下：

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

您应该按如下方式指定 schema：

```hocon

schema {
  fields {
    code = int
    data = string
    success = boolean
  }
}

```

连接器将生成如下数据：

| code |    data     | success |
|------|-------------|---------|
| 200  | get success | true    |

当您指定格式为 `text` 时，连接器不会对上游数据做任何处理，例如：

上游数据如下：

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

连接器将生成如下数据：

|                         content                          |
|----------------------------------------------------------|
| {"code":  200, "data":  "get success", "success":  true} |

### content_field

此参数可以获取响应中的一部分 JSON 数据。如果只需要 `book` 部分，可配置 `content_field = "$.store.book.*"`。

如果您的返回数据类似于这样：

```json
{
  "store": {
    "book": [
      {
        "category": "reference",
        "author": "Nigel Rees",
        "title": "Sayings of the Century",
        "price": 8.95
      },
      {
        "category": "fiction",
        "author": "Evelyn Waugh",
        "title": "Sword of Honour",
        "price": 12.99
      }
    ],
    "bicycle": {
      "color": "red",
      "price": 19.95
    }
  },
  "expensive": 10
}
```

您可以配置 `content_field = "$.store.book.*"`，返回的结果如下所示：

```json
[
  {
    "category": "reference",
    "author": "Nigel Rees",
    "title": "Sayings of the Century",
    "price": 8.95
  },
  {
    "category": "fiction",
    "author": "Evelyn Waugh",
    "title": "Sword of Honour",
    "price": 12.99
  }
]
```

然后您就可以使用更简单的 schema 获得所需的结果，例如：

```hocon
MyHours {
  url = "http://mockserver:1080/contentjson/mock"
  email = "seatunnel@test.com"
  password = "********"
  method = "GET"
  format = "json"
  content_field = "$.store.book.*"
  schema = {
    fields {
      category = string
      author = string
      title = string
      price = string
    }
  }
}
```

### json_field

此参数帮助您配置模式，因此此参数必须与 schema 一起使用。

如果您的数据类似于这样：

```json
{ 
  "store": {
    "book": [
      {
        "category": "reference",
        "author": "Nigel Rees",
        "title": "Sayings of the Century",
        "price": 8.95
      },
      {
        "category": "fiction",
        "author": "Evelyn Waugh",
        "title": "Sword of Honour",
        "price": 12.99
      }
    ],
    "bicycle": {
      "color": "red",
      "price": 19.95
    }
  },
  "expensive": 10
}
```

您可以按如下方式配置任务，获取 `book` 的内容：

```hocon
source {
  MyHours {
    url = "http://mockserver:1080/jsonpath/mock"
    email = "seatunnel@test.com"
    password = "********"
    method = "GET"
    format = "json"
    json_field = {
      category = "$.store.book[*].category"
      author = "$.store.book[*].author"
      title = "$.store.book[*].title"
      price = "$.store.book[*].price"
    }
    schema = {
      fields {
        category = string
        author = string
        title = string
        price = string
      }
    }
  }
}
```

## 变更日志

<ChangeLog />
