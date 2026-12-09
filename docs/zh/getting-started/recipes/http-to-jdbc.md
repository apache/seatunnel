---
sidebar_position: 4
title: HTTP 到 JDBC
---

# HTTP 到 JDBC

当你想从 HTTP API 拉取结构化数据，并把结果落到关系型数据库中时，可以使用这条链路。

## 前置条件

1. 先完成 [跑第一个任务](../locally/run-your-first-job.md)。

2. 安装这条链路需要的插件。先看 [部署 > 下载连接器插件](../locally/deployment.md#下载连接器插件)，然后把 `config/plugin_config` 改成下面这样：

```plugin_config
--seatunnel-connectors--
connector-http-base
connector-jdbc
--end--
```

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep -E 'connector-(http-base|jdbc)'
```

3. 把目标数据库 JDBC 驱动放进 `${SEATUNNEL_HOME}/lib`，并确认 jar 已经落盘：

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'postgresql'
```

4. 运行任务前，先看一眼 HTTP 返回内容。这里直接使用 [Http Source](../../connectors/source/Http.md) 里的示例接口，返回 JSON 顶层应该能看到 `c_string` 和 `c_int` 这些字段：

```bash
curl http://mockserver:1080/example/http
```

如果你的真实接口把有效数据包在更深层字段里，就要先补 `json_field` 或 `content_field`，否则别急着运行。

5. 先准备 PostgreSQL 目标库，并给 sink 用户授予在 `public` schema 自动建表的权限，因为这篇教程使用了 `generate_sink_sql = true`：

```sql
CREATE USER test WITH PASSWORD 'test';
CREATE DATABASE test OWNER test;
```

重新连接到 `test` 库以后，再执行：

```sql
GRANT USAGE, CREATE ON SCHEMA public TO test;
```

## 最小配置

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Http {
    plugin_output = "http_orders"
    url = "http://mockserver:1080/example/http"
    method = "GET"
    format = "json"
    schema = {
      fields {
        c_string = string
        c_int = int
      }
    }
  }
}

sink {
  Jdbc {
    plugin_input = "http_orders"
    driver = "org.postgresql.Driver"
    url = "jdbc:postgresql://postgresql:5432/test?loggerLevel=OFF"
    username = "test"
    password = "test"
    generate_sink_sql = true
    database = "test"
    table = "public.http_orders"
    primary_keys = ["c_string"]
    batch_size = 100
  }
}
```

## 运行任务

把配置保存为 `config/http-to-jdbc.conf`，然后用本地模式运行 SeaTunnel：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/http-to-jdbc.conf -m local
```

## 验证结果

1. 运行任务，确认没有 HTTP 解析错误和 JDBC DDL 错误。
2. 查询目标表，核对行数和 API 返回结果。

```sql
SELECT COUNT(*) FROM public.http_orders;
SELECT c_string, c_int FROM public.http_orders ORDER BY c_string;
```

如果目标表里的数据和 HTTP 返回内容一致，这条链路就是通的。使用默认 mock 返回时，查询结果里应该能看到和 `curl` 输出一致的 `c_string`、`c_int` 值。

## 分页读取嵌套 JSON

本示例使用 Zeta 的本地批处理模式，从本地 HTTP API 读取三条订单并写入 PostgreSQL。
请使用前置条件中安装的连接器、PostgreSQL 驱动和测试数据库。示例假定 PostgreSQL
可通过 `127.0.0.1:5432` 访问。如果测试库地址不同，请修改 JDBC URL。

### 启动测试 API

将以下代码保存为 `orders_api.py`，在单独的终端运行 `python3 orders_api.py`。
API 通过查询参数 `page` 和 `pageSize` 接收页码和每页条数。

```python
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

orders = [
    {"id": 101, "item": "pen"},
    {"id": 102, "item": "notebook"},
    {"id": 103, "item": "ruler"},
]


class OrdersHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        request = urlsplit(self.path)
        if request.path != "/orders":
            self.send_error(404)
            return
        query = parse_qs(request.query)
        page = int(query["page"][0])
        page_size = int(query["pageSize"][0])
        start = (page - 1) * page_size
        page_orders = orders[start:start + page_size]
        body = json.dumps({"data": {"orders": page_orders}}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 18080), OrdersHandler).serve_forever()
```

在另一个终端检查两页响应。

```bash
curl 'http://127.0.0.1:18080/orders?page=1&pageSize=2'
curl 'http://127.0.0.1:18080/orders?page=2&pageSize=2'
```

第 1 页返回两条订单，第 2 页返回一条订单。订单数组位于响应的 `data.orders` 字段下。

```text
{"data":{"orders":[{"id":101,"item":"pen"},{"id":102,"item":"notebook"}]}}
{"data":{"orders":[{"id":103,"item":"ruler"}]}}
```

### 配置并运行分页作业

将以下配置保存到 `${SEATUNNEL_HOME}/config/http-to-jdbc-paged.conf`。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Http {
    plugin_output = "paged_orders"
    url = "http://127.0.0.1:18080/orders"
    method = "GET"
    format = "json"
    params = {
      pageSize = "2"
    }
    keep_page_param_as_http_param = true
    pageing = {
      page_field = "page"
      start_page_number = 1
      total_page_size = 0
      batch_size = 2
    }
    content_field = "$.data.orders[*]"
    schema = {
      fields {
        id = int
        item = string
      }
    }
  }
}

sink {
  Jdbc {
    plugin_input = "paged_orders"
    driver = "org.postgresql.Driver"
    url = "jdbc:postgresql://127.0.0.1:5432/test"
    username = "test"
    password = "test"
    generate_sink_sql = true
    database = "test"
    table = "public.http_paged_orders"
    primary_keys = ["id"]
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

`keep_page_param_as_http_param` 将页码放入 GET 请求的查询参数，API 按
`pageSize = "2"` 返回每页数据。`content_field` 从嵌套响应中提取订单对象，
`schema` 定义每条订单的字段。当 `total_page_size = 0` 时，SeaTunnel 在某一页
提取的记录数少于 `pageing.batch_size` 后结束分页。本例第 1 页有两条记录，
第 2 页有一条记录，SeaTunnel 输出最后一条记录后结束批处理。作业配置中请使用
连接器定义的拼写 `pageing`。

保持测试 API 运行，并执行作业。

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/http-to-jdbc-paged.conf -m local
```

### 核对目标表

在 `test` 数据库中查询示例表的行数及内容。请使用初始为空的示例表进行核对。

```sql
SELECT COUNT(*) FROM public.http_paged_orders;
SELECT id, item FROM public.http_paged_orders ORDER BY id;
```

预期行数为 **3**，数据如下。

| id | item |
| --- | --- |
| 101 | pen |
| 102 | notebook |
| 103 | ruler |

如果 API 返回下一页的游标或令牌，请参阅 [Http Source](../../connectors/source/Http.md)
中的游标分页示例。持续轮询的配置见[流处理模式](../../connectors/source/Http.md#流处理模式)。
如果 API 对相同请求仍返回相同数据，后续轮询可能再次读到这些记录。

## 常见坑

- 返回体是 JSON，但 schema 中字段名或字段类型写错了。
- API 数据是嵌套结构，但没有配置 `content_field` 或 `json_field`。
- 源接口有分页或限流，但作业按单页接口处理。
- JDBC sink 虽然自动建表了，但你选的主键并不能真正唯一标识一条记录。

## 相关文档

- [Http Source](../../connectors/source/Http.md)
- [JDBC Sink](../../connectors/sink/Jdbc.md)
