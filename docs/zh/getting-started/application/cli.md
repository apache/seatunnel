---
sidebar_position: 2
title: 命令行
---

# Application 命令行

使用 `bin/seatunnel-application.sh` 提交、查看、停止或取消应用。所有命令都应指向同一资源平台。

## 命令格式

```bash
bin/seatunnel-application.sh submit -t <target> [-a application.config] [-Dkey=value ...] -c job.conf [--job-id ID] [--restore-job-id ID] ...
bin/seatunnel-application.sh submit -t <target> [-a application.config] [-Dkey=value ...] --restore-application-id ID [--add-config job.conf] ...
bin/seatunnel-application.sh status -t <target> --id APPLICATION_ID -a application.config [--wait] \
  [--wait-timeout <ms>] [--wait-interval <ms>]
bin/seatunnel-application.sh stop -t <target> --id APPLICATION_ID -a application.config [--savepoint]
bin/seatunnel-application.sh cancel -t <target> --id APPLICATION_ID -a application.config
```

内置帮助可以列出全部参数：

```bash
bin/seatunnel-application.sh -h
```

## 参数

| 参数 | 适用操作 | 说明 |
| --- | --- | --- |
| `submit` / `status` / `stop` / `cancel` | 全部 | 操作类型，位于第一个位置参数 |
| `-t`、`--target` | 全部 | 运行 application 的资源平台 |
| `-c`、`--config` | submit | 新提交必填。每个作业指定一个文件，可重复。 |
| `-a`、`--application-config` | 全部 | 包含公共选项和平台选项的可选部署文件；也可通过 `-D` 提供选项 |
| `-Dkey=value` | 全部 | 覆盖单个非敏感的 `application.*` / `kubernetes.*` 部署选项（例如 `-Dapplication.worker-count=4`），可重复；作业 `${...}` 变量在 Pod 内解析，不在提交机替换 |
| `--id` | status、stop、cancel | `submit` 打印的平台 application ID |
| `--wait` | submit、status | 轮询直到终态 |
| `--wait-timeout <ms>` | submit、status | `--wait` 等待终态的最长时间（毫秒），超时后带最后状态报错；默认 `0` 表示一直等待。需配合 `--wait` |
| `--wait-interval <ms>` | submit、status | `--wait` 的状态轮询间隔（毫秒），默认 `500`。需配合 `--wait` |
| `--job-id` | submit | 指定原生 Zeta 作业 ID，不指定时自动生成 |
| `--restore-job-id` | submit | 用该历史作业 ID 的最新有效 checkpoint 恢复前一个配置文件对应的作业 |
| `--restore-application-id` | submit | 按旧应用 ID 恢复所有未完成的作业，无需原配置文件 |
| `--add-config` | submit | 恢复应用时追加一个作业，可重复 |
| `--savepoint` | stop | 为运行中的作业分别触发 savepoint 并停止 |

## 操作行为

| 操作 | 做什么 | 结果 |
| --- | --- | --- |
| `submit` | 完成作业本地化，在平台上创建 application 并启动 | 打印应用 ID 和提交时分配的各作业 ID |
| `status` | 读取平台状态并映射为 `ApplicationStatus` | 打印 application ID 与状态；普通查询成功时返回 `0`；带 `--wait` 时遵循[等待退出码规则](#状态与等待) |
| `stop` | 默认与 `cancel` 相同。加 `--savepoint` 时连接运行中的 Master | 打印停止请求结果 |
| `cancel` | 删除 application 及其自有资源 | 打印 application ID 与取消结果 |

## 并发提交多个作业

```bash
bin/seatunnel-application.sh submit -t kubernetes -a kubernetes.conf \
  -c orders.conf --job-id 101 --restore-job-id 91 \
  -c customers.conf --job-id 102 \
  -c inventory.conf
```

订单作业从 91 的 checkpoint 恢复，客户和库存作业从头启动。库存作业的 ID 自动生成。
重复 `-c` 时，ID 参数只属于前一个文件。单作业仍可把 ID 放在 `-c` 前。`env.job.name` 可以省略或重复。
所有作业共享 Worker，需为并发作业预留足够的 slot。任一作业失败会取消其余未结束的作业。
参见[停止、恢复与追加作业](kubernetes/checkpoint-recovery.md)。

## submit 立即返回

`submit` 在平台接受并启动 application 后立即返回，镜像拉取、准入和调度慢都不会让命令失败；
需要终态时加 `--wait` 在同一命令内等待：

```bash
bin/seatunnel-application.sh submit -t <target> -a application.config -c job.conf --wait
```

新提交要指定 `-c`。按应用恢复时传入 `--restore-application-id`，可通过 `--add-config` 追加作业。作业文件中的 `${VAR}` 由 Master 使用运行环境中的变量解析，可用于引用凭据。

通过 `-D` 提供所需部署选项时，可以省略部署文件（`-a`）。两者同时提供时，`-D` 覆盖文件值。
平台配置校验仍然生效：省略 `-a` 不代表不完整的部署配置可以提交成功。

## 状态与等待

`status` 默认只读一次快照；加 `--wait` 后持续轮询直到终态。`--wait-timeout` 可以限制轮询时长，
超时后带最后状态报错退出；默认 `0` 表示一直等待，与 attached 客户端语义一致。`--wait-interval`
控制轮询间隔。平台无关的状态定义如下：

| 状态 | 含义 |
| --- | --- |
| `CREATED` | 平台已接受提交，尚未启动控制面 |
| `DEPLOYING` | 平台正在准备控制面 |
| `RUNNING` | application 正在运行，Worker 或作业可能仍在启动 |
| `SUCCEEDED` | 所有作业成功结束或通过 savepoint 停止 |
| `FAILED` | 启动、执行或可上报的清理失败 |
| `CANCELED` | 平台报告已取消 |
| `UNKNOWN` | 已知 application 的平台状态暂时无法映射 |

`SUCCEEDED`、`FAILED`、`CANCELED` 为终态，`--wait` 在终态停止；平台无法确定 application
结果时（`UNKNOWN`）也会停止。`status --wait` 和 `submit --wait` 在 `FAILED` 时退出码为 `1`，
在 `UNKNOWN` 时退出码为 `2`，表示无法确定成功或失败，而不是认定应用失败。
`SUCCEEDED` 和 `CANCELED` 仍返回 `0`。不带 `--wait` 的 `status` 打印快照后返回 `0`，
包括 `FAILED` 和 `UNKNOWN`；查询异常仍以非零码退出。不要把所有非零退出码都当成应用失败：

```bash
if bin/seatunnel-application.sh status -t <target> --id "$APP_ID" -a application.config --wait; then
  result=0
else
  result=$?
fi
case "$result" in
  0) echo "application status reported; inspect the printed status" ;;
  2) echo "application $APP_ID outcome is unknown" ;;
  *) echo "application failed or the command could not complete (exit $result)" ;;
esac
```

## cancel

`cancel` 请求平台移除 application：自有资源随之删除，SeaTunnel 之外管理的对象不受影响。已取消
或已完成的 application 能保留多久，取决于平台自身的保留策略。

各操作在具体平台上的行为见对应平台指南。
