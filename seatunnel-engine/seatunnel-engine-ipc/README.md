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

[中文](README_zh.md)

`IpcChannel` owns a connected input/output stream pair. It frames messages in both directions.
The application defines message types, serialization, acknowledgements and retries.

## Open a channel

Use `IpcSettings.builder()` for immutable settings. Here `callback` receives the disconnect cause
and `receive` consumes the borrowed stream synchronously on the reader thread.

```java
IpcSettings settings = IpcSettings.builder().build();
IpcChannel channel = new IpcChannel(input, output, settings, callback);
channel.start(pipeline -> pipeline.addLast((ctx, frame) -> receive(frame.header.id, frame.payload)));
channel.write(new OutboundFrame<>(1L, 9, out -> out.write(bytes)));
```

Start once and keep the reader free for replies. A successful built-in write confirms local admission only.
Close when done. Closing discards queued frames and calls `callback` once before stream closure to unblock I/O.

## Customize scheduling and admission

Configure each policy independently. Use a fresh `IpcWriteScheduler<String>` per channel.
Type 7 gets four slots and 128 KiB for retained arrays. The wire still limits each priority
payload to 16 KiB and each boundary to two insertions.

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

Each channel creates its own `DefaultCallbackLifecycle` unless you provide a fresh instance
with `.callbackLifecycle(lifecycle)`. Override `transportAdmission()` to customize the transport
gate or implement `CallbackLifecycle` to control both handler groups. Both must observe the
same stop signal. Endpoint callbacks defer cleanup until they return. Blocking transport reads
must allow stream closure to unblock them.

Closing a channel stops dispatch through existing handler contexts before a concurrent
`close()` can return. The channel then calls `CallbackLifecycle.stopAdmission()` outside its
lock, even if the channel closes before startup or while the initializer is running.
Only a fully registered pipeline published by the channel receives `channelInactive`.
Keep lifecycle methods nonblocking. A handler may close its own channel and return
before `channelInactive` releases its resources.

Inbound handlers declare `inboundType()` and run in registration order. Outbound handlers run
in reverse. Their `matchOutbound` returns the original message or `null` to skip it. For an
application-defined `Command`, use `IpcOutboundHandler.match(Command.class, message)`. Extract
the key once in the handler's `write` method and forward the value with the frame.

```java
Function<Command, String> key = Command::taskId;
ctx.write(new OutboundFrame<>(command.id(), command.type(), key.apply(command), command::writeTo));
```

Omit the key with the three-argument frame constructor. The key stays local. The encoder checks non-null keys against the registered class before serialization.
The default scheduler ignores keys, preserves FIFO within each class, alternates when both queues are
ready and inserts only priority frames between segments. A custom scheduler may also insert a normal
frame that fits in one segment. An insertion keeps its original traffic class and budget.
For per-key ordering, never pass an older queued or active frame with
the same key. Order starts at enqueue, after concurrent encoding.

## Budget and ownership

- Each outbound class defaults to four slots. Normal bytes default to `maxMessageBytes` (64 MiB).
  Default priority bytes equal `segmentBytes * min(maxPending, maxInterleavedFrames)`. Each priority payload
  must fit in one segment. A custom `IpcBudgetPolicy` can map types to shared or isolated pools.
- A full outbound pool rejects the write immediately. Streaming encoders charge allocated pages.
  `IpcPayload.takeOwnership(bytes)` avoids a staging copy. Never mutate the array again, even after
  rejection. Slices charge retained arrays. The writer returns the reservation on flush or discard.
- By default there is no inbound pool. Bound any application queue retaining `bufferedPayload()`.
  Use `policy.withInbound(...)` to reserve the declared length before allocation. Exhaustion closes the
  channel. A shared pool must have room for the interrupted frame and each insertion.
  With an inbound pool, for async work call `frame.takeOwnership()` during dispatch and close the returned handle
  on completion, rejection or discard. Include outstanding handles when sizing the pool.

## Version 1 framing

The connection prefix and frame headers both use version 1. An unsupported version or a mismatched
prefix closes the channel before delivery. Message limits and budgets are local.

| Part | Layout in network byte order |
| --- | --- |
| 44-byte prefix once per direction, before the first frame | `0x53544601` (4 bytes), segment size (4), insertion limit (4), priority bitmap (32). Type `t` uses bit `t % 8` of byte `t / 8`, low bit first. |
| 18-byte frame header | `STIP` (4 bytes), version 1 (1), unsigned type (1), positive ID (8), logical payload length (4). |
| After each non-final segment | Zero to `maxInterleavedFrames` insertions, each a byte `1` and a complete single-segment frame, then exactly one byte `0`. No marker follows the final segment. |

Both peers must agree on segment size (default 64 KiB), insertion limit (default one) and all 256
type classifications (default all normal). Inserted frames reach the handler before the interrupted frame.
