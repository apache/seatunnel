/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.ipc.transport;

import org.apache.seatunnel.engine.ipc.codec.SchedulableFrame;

import java.util.function.Consumer;

/**
 * Selects the send order of already encoded frames on one connection. Install a fresh, empty
 * instance per channel. The default scheduler alternates traffic classes and preserves FIFO within
 * each class. Custom implementations may use the local key and header without decoding payloads.
 *
 * <p>The writer serializes queue operations under its monitor. Offers run on producer threads,
 * polls on the writer and drain on the thread stopping the channel. Keep these operations short,
 * nonblocking and free of I/O, callbacks into the channel and external locks. The scheduler owns
 * only the queue. Return each offered instance exactly once via poll, interleaving or drain. Never
 * wrap, replace or keep a frame after removing it.
 *
 * <p>Ordering starts at successful admission, not at the start of concurrent serialization. To
 * preserve order for a key, select only the oldest queued frame for that key and do not pass a
 * frame still being written with the same key. Delivery and processing order at the peer are
 * outside this contract.
 *
 * @param <K> type of the application-supplied, local-only ordering key
 */
public interface IpcWriteScheduler<K> {

    /**
     * @return the stable runtime type used to check non-null keys before invoking the serializer
     */
    Class<K> orderingKeyType();

    /**
     * Enqueue exactly once. A failure rejects the submission and the encoder returns its budget. If
     * throwing, leave the queue unchanged.
     *
     * @param frame admitted frame, possibly with a null key
     */
    void offer(SchedulableFrame<K> frame);

    /**
     * Remove the next complete frame to send at a frame boundary. A failure terminates the
     * connection and must leave every unreturned frame available for drain.
     *
     * @return one previously offered frame, or null only when empty
     */
    SchedulableFrame<K> poll();

    /**
     * Remove one frame to insert between payload segments. The writer repeats this call until it
     * reaches the configured limit or receives null. The default scheduler selects only priority
     * frames. A custom scheduler may also select a normal frame that fits in one segment and
     * respects its ordering constraints. A longer frame terminates the connection before the
     * insertion marker is written.
     *
     * @param current interrupted frame, already removed by {@link #poll()} and owned by the writer
     * @return one queued single-segment frame, or null to resume the current payload
     */
    SchedulableFrame<K> pollInterleaved(SchedulableFrame<K> current);

    /**
     * Empty all queues on shutdown, including after a failed poll. This is the last queue
     * operation. It must not throw or include frames already removed by the writer.
     *
     * @param discard writer-provided cleanup to invoke once per remaining frame before returning
     */
    void drain(Consumer<? super SchedulableFrame<K>> discard);
}
