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

package io.debezium.connector.base;

import org.junit.jupiter.api.Test;

import io.debezium.util.LoggingContext;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ChangeEventQueueTest {

    @Test
    void enqueueWakesAnIdleConsumerBeforeThePollTimeout() throws Exception {
        ChangeEventQueue<Integer> queue = newQueue();
        FutureTask<List<Integer>> result = new FutureTask<>(queue::poll);
        Thread consumer = new Thread(result, "cdc-queue-test-consumer");
        consumer.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (consumer.getState() != Thread.State.TIMED_WAITING
                    && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertEquals(Thread.State.TIMED_WAITING, consumer.getState());

            queue.enqueue(1);
            assertEquals(Collections.singletonList(1), result.get(1, TimeUnit.SECONDS));
        } finally {
            result.cancel(true);
            consumer.join(TimeUnit.SECONDS.toMillis(2));
        }
    }

    @Test
    void drainsBufferedRecordsInOrderBeforePropagatingTheProducerFailure() throws Exception {
        ChangeEventQueue<Integer> queue = newQueue();
        queue.enqueue(1);
        queue.enqueue(2);
        queue.enqueue(3);
        RuntimeException failure = new IllegalStateException("source disconnected");
        queue.producerException(failure);

        assertEquals(Arrays.asList(1, 2), queue.poll());
        assertEquals(Collections.singletonList(3), queue.poll());
        assertSame(failure, assertThrows(IllegalStateException.class, queue::poll));
    }

    private ChangeEventQueue<Integer> newQueue() {
        return new ChangeEventQueue.Builder<Integer>()
                .pollInterval(Duration.ofSeconds(3))
                .maxQueueSize(8)
                .maxBatchSize(2)
                .loggingContextSupplier(() -> LoggingContext.forConnector("test", "cdc", "poll"))
                .build();
    }
}
