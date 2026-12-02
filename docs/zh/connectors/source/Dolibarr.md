<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-dolibarr.md';

# Dolibarr

Dolibarr Source 批量读取一个 Dolibarr REST 资源。安装 `connector-http-dolibarr`，将 Source 并行度设为 1。
启用 REST 模块，并授予 API 用户所选资源对应模块的读取权限。

| 资源 | REST 路径 | 记录标识 |
| --- | --- | --- |
| `products` | `/products` | 产品 ID |
| `product_category_ids` | `/products/{id}/categories` | 分类 ID，父资源为产品 |
| `product_categories` | `/categories` | 分类 ID |
| `customer_invoices` | `/invoices` | 客户发票 ID |
| `customer_invoice_lines` | `/invoices/{id}/lines` | 明细 ID，父资源为发票 |
| `customers` | `/thirdparties?mode=1` | 往来单位 ID |
| `supplier_invoices` | `/supplierinvoices` | 供应商发票 ID |
| `supplier_invoice_lines` | `/supplierinvoices/{id}/lines` | 明细 ID，父资源为发票 |
| `suppliers` | `/thirdparties?mode=4` | 往来单位 ID |
| `users` | `/users` | 内部用户 ID |
| `company` | `/setup/company` | 接口提供的公司 ID |
| `customer_invoice_payments` | `/invoices/{id}/payments` | 付款参考号，父资源为发票 |
| `supplier_invoice_payments` | `/supplierinvoices/{id}/payments` | 付款参考号，父资源为发票 |

如果 API 用户具备库存读取权限，产品记录会包含库存数据。公司资料需要管理员权限，或由部署管理员明确允许该用户读取。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `entity_id` | STRING | 资源 ID 或付款参考号，接口缺省时可为 null |
| `parent_id` | STRING | 子资源所属产品或发票的 ID，其他资源为 null |
| `modified_at` | BIGINT | Unix 秒级修改时间，子资源继承父记录时间 |
| `data` | STRING | 保留原生字段与对应关系或价格别名的紧凑 JSON |

发票头省略嵌套明细。发票明细可通过对应资源读取。商品分类关系包含产品和分类标识。
内部用户记录会排除 API 密钥和已知密码字段。其他资源字段保留 null、字符串金额和数字精度。

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `api_url` | string | 是 | | HTTPS Dolibarr 部署地址，可含部署路径和端口，支持 `/api/index.php` 后缀 |
| `token` | string | 是 | | Dolibarr API 密钥，通过 `DOLAPIKEY` 请求头传递 |
| `resource` | string | 是 | | 上表中的一个资源 |
| `start_date` | string | 否 | | ISO-8601 修改时间下界，包含边界，适用于有修改时间的资源及子资源的父记录 |
| `page_size` | int | 否 | 100 | 分页列表请求行数，范围 1 到 1000 |
| `max_pages` | int | 否 | 10000 | 父资源和输出页的合计上限，范围 1 到 100000 |
| `connect_timeout_ms` | int | 否 | 10000 | 每次尝试的 TCP 连接超时 |
| `read_timeout_ms` | int | 否 | 30000 | 每次尝试的套接字读超时 |
| `request_deadline_ms` | int | 否 | 120000 | 单页请求含重试的总时限 |
| `max_attempts` | int | 否 | 4 | 单页 GET 总尝试次数，范围 1 到 10 |
| `max_response_bytes` | int | 否 | 8388608 | 传输和解码后响应的独立字节上限 |
| `tls_trust_certificate` | string | 否 | | 可选的 Worker PEM 或 DER 信任锚绝对路径 |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Dolibarr {
    api_url = "https://erp.example.org/dolibarr"
    token = "${DOLIBARR_API_KEY}"
    resource = "customer_invoice_lines"
    start_date = "2025-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## 分页与恢复

Dolibarr 列表按行标识分页。Source 按 API 返回的修改时间在本地过滤。
供应商发票使用 `tms`，缺省时使用 `date_modification`。用户使用 `datem`，其他有日期的资源使用 `date_modification`。
配置 `start_date` 时，缺失修改时间会导致读取失败。每条符合条件的父记录都会读取其全部子记录。
省略 `start_date` 可读取当前可访问的数据，公司资料无修改时间筛选。

Source 校验部署主机名并拒绝重定向。检查点保存页与行偏移，恢复时校验未完成的输出页和当前父页。
恢复需要保持相同的部署、API 密钥、资源、修改时间下界和分页配置。API 返回实时列表，页间可能发生变化。
参见 [Dolibarr REST API 指南](https://wiki.dolibarr.org/index.php/Module_Web_Services_REST)。

## 变更日志

<ChangeLog />
