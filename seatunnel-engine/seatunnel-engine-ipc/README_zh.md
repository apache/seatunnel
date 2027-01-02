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

# SeaTunnel Engine IPC

[English](README.md)

`IpcChannel` 接管一对已连接的输入输出流，负责双向收发消息帧。
应用负责建立连接、定义消息类型、序列化、确认和重试。

## 建立通道

通过 `IpcSettings.builder()` 构建不可变配置。示例中的 `callback` 接收断开原因，
`receive` 在读取线程上同步消费借用的载荷流。

```java
IpcSettings settings = IpcSettings.builder().build();
IpcChannel channel = new IpcChannel(input, output, settings, callback);
channel.start(pipeline -> pipeline.addLast((ctx, frame) -> receive(frame.header.id, frame.payload)));
channel.write(new OutboundFrame<>(1L, 9, out -> out.write(bytes)));
```

每个通道只能启动一次。避免阻塞读取线程，以便它继续处理回复。内置写入流程成功返回仅表示本地已接收该帧。
使用完毕后关闭通道。关闭时会丢弃排队中的帧，并在关闭底层流之前调用一次 `callback`，让连接持有者有机会解除 I/O 阻塞。

## 自定义调度和预算

调度器、预算策略和回调生命周期可分别配置。每个通道使用独立的 `IpcWriteScheduler<String>` 实例。
示例中类型 7 的出站预算为 4 个帧槽位和 128 KiB 的底层数组容量。
每个分段边界最多插入两帧，每个优先帧的载荷仍不能超过 16 KiB。

```java
IpcSettings settings = IpcSettings.builder()
        .segmentBytes(16 * 1024)
        .maxInterleavedFrames(2)
        .priorityTypes(type -> type == 7)
        .build();
IpcChannel channel = IpcChannel.builder(input, output)
        .settings(settings)
        .scheduler(String.class, scheduler)
        .budgetPolicy(new DefaultIpcBudgetPolicy(settings, new IpcBudget(4, 128 * 1024)))
        .disconnected(callback)
        .build();
```

每条通道默认创建独立的 `DefaultCallbackLifecycle`，也可以通过 `.callbackLifecycle(lifecycle)`
传入专属实例。只需定制传输侧准入时，可继承默认实现并重写 `transportAdmission()`。
需要同时定制两类回调时，可实现 `CallbackLifecycle`。两者必须共享停止信号。
业务回调返回后才能清理其资源，阻塞中的传输读取则必须允许通道关闭底层流来解除阻塞。

并发调用 `close()` 时，通道先停止已有 Handler 上下文的事件分发，再在锁外调用
`CallbackLifecycle.stopAdmission()`。即使另一次 `close()` 先返回，旧上下文也无法继续收发消息。
启动前或初始化期间关闭通道也会触发生命周期的停止通知。只有注册完成并由通道发布的
Pipeline 才会收到 `channelInactive` 事件。
生命周期方法应避免阻塞。Handler 可以在回调内关闭通道，待回调返回后再由 `channelInactive` 清理资源。

入站处理器通过 `inboundType()` 声明类型，按注册顺序执行。出站处理器按相反顺序执行。
`matchOutbound` 返回原消息表示匹配，返回 `null` 表示跳过。
以应用定义的 `Command` 为例，出站处理器可用 `IpcOutboundHandler.match(Command.class, message)`
匹配消息，再在 `write` 中提取一次排序键，将键值随帧传给下一步。

```java
Function<Command, String> key = Command::taskId;
ctx.write(new OutboundFrame<>(command.id(), command.type(), key.apply(command), command::writeTo));
```

不需要排序键时可调用三参数构造方法。排序键只在本地使用。编码器在序列化前检查非空键是否符合注册的类型。
默认调度器忽略排序键，每类流量各自先进先出。两个队列都有数据时轮流取帧，分段之间只插入优先帧。
自定义调度器也可插入载荷不超过一个分段的普通帧，插帧仍使用原有的流量分类和预算池。
需要按键保序时，
应避免越过同键且更早入队的帧，包括正在写出的帧。顺序从并发编码完成并成功入队时算起。

## 预算与所有权

- 默认每类出站流量各有 4 个帧槽位。普通帧的字节预算默认等于 `maxMessageBytes`（64 MiB）。
  优先帧的默认字节预算为 `segmentBytes * min(maxPending, maxInterleavedFrames)`，每个优先帧的载荷最多占一个分段。
  自定义 `IpcBudgetPolicy` 可以按类型共享或隔离预算池。
- 出站预算耗尽时立即拒绝本次写入。流式编码按实际分配的页容量计费。
  `IpcPayload.takeOwnership(bytes)` 可省去中间拷贝。即使写入被拒绝，也不能再修改已移交的数组。
  切片按实际保留的底层数组容量计费。写出线程在刷出或丢弃帧后归还预算。
- 默认没有入站预算池。应用保留 `bufferedPayload()` 时应限制自己的队列容量。
  用 `policy.withInbound(...)` 配置接收池后，读取线程在分配内存前按声明长度预留预算，耗尽时关闭通道。
  共用接收池时，需要同时为被中断的帧和插入帧留出容量。
  配置接收池后，异步处理需在回调内调用 `frame.takeOwnership()`，在任务完成、被拒绝或被丢弃时关闭返回的句柄。
  设置接收池大小时应计入未释放的句柄。

## V1 分帧协议

连接前缀和帧头统一使用版本 1。版本不受支持或前缀不匹配时，通道会在交付消息前关闭。
消息大小上限和预算可由两端分别配置。

| 部分 | 按网络字节序编码的内容 |
| --- | --- |
| 44 字节前缀，每个方向在首帧前写一次 | `0x53544601`（4 字节）、分段大小（4）、插入帧数上限（4）、优先类型位图（32）。类型 `t` 对应第 `t / 8` 个字节的第 `t % 8` 位，从最低位和下标 0 算起。 |
| 18 字节帧头 | `STIP`（4 字节）、版本 1（1）、无符号类型（1）、正数 ID（8）、载荷逻辑长度（4）。 |
| 每个非末尾分段之后 | 可插入 0 到 `maxInterleavedFrames` 帧，每次先写一个字节 `1`，再写完整的单分段帧。最后写且仅写一个字节 `0`。末尾分段之后没有标记。 |

两端的分段大小（默认 64 KiB）、插入帧数上限（默认 1）和全部 256 个类型的分类（默认均为普通）必须一致。
处理器会先收到插入帧，再收到被中断的帧。
