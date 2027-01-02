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

import ChangeLog from '../changelog/connector-http-dockerhub.md';

# DockerHub

DockerHub Source 批量读取 Docker Hub 用户或组织的公开仓库元数据。
安装 `connector-http-dockerhub`，并将 Source 并行度设为 1。

连接器访问 `https://hub.docker.com` 的公开命名空间列表接口，按仓库名称排序分页，
校验 HTTPS 主机名并拒绝重定向。该列表接口支持匿名访问。参见
[Docker Hub API 参考](https://docs.docker.com/reference/api/hub/latest/operations/listNamespaceRepositories/)。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `entity_id` | STRING | 仓库标识，格式为 `namespace/name` |
| `namespace` | STRING | 配置的 Docker Hub 用户或组织 |
| `name` | STRING | 仓库名称 |
| `data` | STRING | 保留原生仓库字段的紧凑 JSON |

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `namespace` | string | 是 | | Docker Hub 用户或组织的小写名称 |
| `page_size` | int | 否 | 10 | 每页请求的仓库数量，范围 1 到 100 |
| `max_pages` | int | 否 | 10000 | 仓库列表总页数上限，范围 1 到 100000 |
| `connect_timeout_ms` | int | 否 | 10000 | 每次尝试的 TCP 连接超时 |
| `read_timeout_ms` | int | 否 | 30000 | 每次尝试的套接字读取超时 |
| `request_deadline_ms` | int | 否 | 120000 | 单页总时限，含限流等待和重试 |
| `max_attempts` | int | 否 | 4 | 单页 GET 请求总尝试次数，范围 1 到 10 |
| `max_response_bytes` | int | 否 | 8388608 | 传输和解压后响应的独立字节上限 |
| `tls_trust_certificate` | string | 否 | | 可选的 Worker PEM 或 DER 信任锚文件绝对路径 |

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DockerHub {
    namespace = "apache"
  }
}
sink {
  Console {}
}
```

## 分页与恢复

Source 校验下一页链接，再为配置的命名空间构造请求。Docker Hub 返回空的下一页链接时结束。
仓库总数可能在扫描期间变化。

检查点保存下一页位置或当前页的发布偏移。恢复时，Source 会先校验当前页记录及续页信息，再使用保存的偏移。
恢复需要保持命名空间、页大小及总页数限制一致。接口返回实时列表，页间变化可能影响读到的记录，新作业可能重读。

## 变更日志

<ChangeLog />
