---
sidebar_position: 4
title: HTTP to JDBC
---

# HTTP to JDBC

Use this recipe when you want to pull structured data from an HTTP API and store the result in a relational database.

## Prerequisites

1. Finish [Run your first job](../locally/run-your-first-job.md).

2. Install the plugins required by this recipe. Follow [Deployment > Download The Connector Plugins](../locally/deployment.md#download-the-connector-plugins), then keep only the plugins below in `config/plugin_config`:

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

3. Put the target database JDBC driver into `${SEATUNNEL_HOME}/lib`, then confirm the jar is visible:

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'postgresql'
```

4. Inspect the HTTP response before running the job. The sample endpoint from the [Http source](../../connectors/source/Http.md) should return a JSON body that contains top-level fields such as `c_string` and `c_int`:

```bash
curl http://mockserver:1080/example/http
```

If your real API nests the useful records under another field, define `json_field` or `content_field` before you continue.

5. Prepare the PostgreSQL target database and grant the sink user permission to create tables in `public`, because this recipe uses `generate_sink_sql = true`:

```sql
CREATE USER test WITH PASSWORD 'test';
CREATE DATABASE test OWNER test;
```

Reconnect to database `test`, then run:

```sql
GRANT USAGE, CREATE ON SCHEMA public TO test;
```

## Minimal configuration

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

## Run the job

Save the config as `config/http-to-jdbc.conf`, then run SeaTunnel in local mode:

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/http-to-jdbc.conf -m local
```

## Validation result

1. Run the job and confirm there are no HTTP parse or JDBC DDL errors.
2. Query the target table and compare the row count with the API response.

```sql
SELECT COUNT(*) FROM public.http_orders;
SELECT c_string, c_int FROM public.http_orders ORDER BY c_string;
```

If the rows in the target table match the HTTP response, the pipeline is working. With the default mock response, you should see the same `c_string` and `c_int` values you saw in `curl`.

## Read nested JSON across multiple pages

This example uses Zeta in local batch mode. It reads three orders from a local HTTP API
and writes them to PostgreSQL. Use the plugins, PostgreSQL driver, and test database
from the prerequisites above. The example assumes PostgreSQL is reachable at
`127.0.0.1:5432`. Adjust the JDBC URL if your test database uses a different address.

### Start a test API

Save the following as `orders_api.py` and run `python3 orders_api.py` in a separate
terminal. The API accepts `page` and `pageSize` as query parameters.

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

Check both pages from another terminal.

```bash
curl 'http://127.0.0.1:18080/orders?page=1&pageSize=2'
curl 'http://127.0.0.1:18080/orders?page=2&pageSize=2'
```

Page 1 returns two orders and page 2 returns one order. The response array is nested
under `data.orders`.

```text
{"data":{"orders":[{"id":101,"item":"pen"},{"id":102,"item":"notebook"}]}}
{"data":{"orders":[{"id":103,"item":"ruler"}]}}
```

### Configure and run the paginated job

Save the following as `${SEATUNNEL_HOME}/config/http-to-jdbc-paged.conf`.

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

`keep_page_param_as_http_param` places the page number in the GET query string, and
the API uses `pageSize = "2"` to set its page size. `content_field` selects the order
objects from the nested response, and `schema` describes the fields on each order.
With `total_page_size = 0`, SeaTunnel stops after a page has fewer extracted records
than `pageing.batch_size`. Here it reads page 1 with two orders, reads page 2 with one
order, and ends the batch after emitting that last row. Use the connector's spelling
`pageing` in the job configuration.

Run the job while the test API is running.

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/http-to-jdbc-paged.conf -m local
```

### Verify the target rows

In the `test` database, check the row count and the contents of the example table.
Start with a fresh example table for this check.

```sql
SELECT COUNT(*) FROM public.http_paged_orders;
SELECT id, item FROM public.http_paged_orders ORDER BY id;
```

Expect a count of **3** and the following rows.

| id | item |
| --- | --- |
| 101 | pen |
| 102 | notebook |
| 103 | ruler |

For APIs that return a next-page token, see the cursor pagination examples in
[Http source](../../connectors/source/Http.md). To poll repeatedly, see
[Streaming Mode](../../connectors/source/Http.md#streaming-mode). A later poll can
return the same rows if the API keeps serving them for the same request.

## Common pitfalls

- The response body is JSON, but the configured schema does not match the actual field names or types.
- The API data is nested, but `content_field` or `json_field` is not configured.
- Pagination or rate limits exist on the source API, but the job treats it as a single-page endpoint.
- The JDBC sink auto-creates a table, but the chosen primary key does not uniquely identify records.

## Related docs

- [Http source](../../connectors/source/Http.md)
- [JDBC sink](../../connectors/sink/Jdbc.md)
