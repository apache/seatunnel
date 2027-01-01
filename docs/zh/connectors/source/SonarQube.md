<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at
http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-sonarqube.md';

# SonarQube

> SonarQube Community Build 源连接器

`SonarQube` 源连接器通过 [SonarQube Web API](https://docs.sonarsource.com/sonarqube-community-build/extension-guide/web-api) 读取一个项目主分支的当前度量值。`GET /api/measures/component` 返回的每个度量值对应一行。

## 支持的特性

- 有界批量读取，源并行度为 `1`。不支持历史记录、增量或精确一次读取。
- 显式指定项目；不支持项目发现、规则或问题导出、拉取请求分析，也不支持选择分支。
- 服务端允许匿名浏览时，公开项目无需令牌。私有项目使用具有 Browse 权限的用户令牌，无需管理员权限。

## 选项

| 名称 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `base_url` | String | 是 | 服务基础地址，包含上下文路径（如有），例如 `https://sonar.example.org/sonarqube`。 |
| `project_key` | String | 是 | 精确的 SonarQube 项目标识，而不是显示名称。 |
| `metric_keys` | List of String | 是 | 1 到 50 个不重复的[度量标识](https://docs.sonarsource.com/sonarqube-community-build/user-guide/code-metrics/metrics-definition)。 |
| `token_env` | String | 否 | 存放 SonarQube 用户令牌的 Worker 环境变量名称。要求 HTTPS。不要把令牌写入任务配置。 |

## 资源限制与恢复

解压后的报告最多为 2 MiB。响应头最多 100 项，每行最多 16 KiB；代理 CONNECT 拒绝响应在原生隧道缓冲或清理读取之前限制为 2 MiB。过大或格式错误的响应会明确失败。这些是固定安全限制，不是新增配置选项。

连接和 Socket 空闲超时仍为 30 秒。获取并完整校验报告另有 120 秒的总时限；等待输出已校验的行、下游行限速及 checkpoint 协作不占用该请求时限。每次 poll 最多接收一行，使引擎可以在行间协调 checkpoint。取消任务会中止连接器持有的请求，并阻止迟到数据或成功结束信号。

恢复时会重新读取整个项目的当前报告，包括之前已输出的度量，不会从保存的度量位置继续。新的报告可以与之前不同；支持 checkpoint/savepoint 协作并不提供远端快照或源端精确一次保证。

连接器的 HTTP 诊断保护 Bearer 凭据、报告专属内容以及上游原始认证挑战、状态和错误详情。已配置的项目、度量、路由及主体标识仍是普通诊断信息。用户主动选择的 Sink 输出遵循该 Sink 设置；私有项目权限和实际服务访问仍需在部署环境验证。

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `project_key` | STRING | 项目标识。 |
| `project_name` | STRING | 项目显示名称。 |
| `metric_key` | STRING | API 返回的度量标识。 |
| `value` | STRING | 当前整体度量值，按 API 文本原样输出；未返回时为 null。 |
| `best_value` | BOOLEAN | 当前结果是否为最优值；未指定时为 null。 |
| `measure` | STRING | 度量对象的紧凑 JSON，保留新代码周期字段（如有）。 |

API 未返回的度量不会被补行；空度量数组不产生输出。HTTP 错误、重定向或不一致的响应会使任务失败。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  SonarQube {
    base_url = "https://sonar.example.org/sonarqube"
    project_key = "example:app"
    metric_keys = ["ncloc", "coverage", "new_coverage"]
    token_env = "SONARQUBE_READ_TOKEN"
  }
}

sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
