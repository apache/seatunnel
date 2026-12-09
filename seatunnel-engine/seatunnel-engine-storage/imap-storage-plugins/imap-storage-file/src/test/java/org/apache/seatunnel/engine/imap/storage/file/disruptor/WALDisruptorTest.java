/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.imap.storage.file.disruptor;

import org.apache.seatunnel.engine.imap.storage.file.bean.IMapFileData;
import org.apache.seatunnel.engine.imap.storage.file.config.FileConfiguration;
import org.apache.seatunnel.engine.imap.storage.file.future.RequestFuture;
import org.apache.seatunnel.engine.imap.storage.file.future.RequestFutureCache;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.condition.OS.LINUX;
import static org.junit.jupiter.api.condition.OS.MAC;

@EnabledOnOs({LINUX, MAC})
public class WALDisruptorTest {

    private static final String FILEPATH = "/tmp/WALDisruptorTest/";

    private static WALDisruptor DISRUPTOR;

    private static FileSystem FS;

    private static final Configuration CONF;

    static {
        CONF = new Configuration();
        CONF.set("fs.defaultFS", "file:///");
        CONF.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem");
    }

    @Test
    void testProducerAndConsumer() throws IOException {
        FS = FileSystem.get(CONF);
        DISRUPTOR =
                new WALDisruptor(FS, FileConfiguration.HDFS, FILEPATH, new ProtoStuffSerializer());
        IMapFileData data;
        for (int i = 0; i < 100; i++) {
            data =
                    IMapFileData.builder()
                            .deleted(false)
                            .key(("key" + i).getBytes())
                            .keyClassName(String.class.getName())
                            .value(("value" + i).getBytes())
                            .valueClassName(String.class.getName())
                            .timestamp(System.nanoTime())
                            .build();
            long requestId = RequestFutureCache.getRequestId();
            RequestFutureCache.put(requestId, new RequestFuture());
            DISRUPTOR.tryAppendPublish(data, requestId);
        }
        DISRUPTOR.close();
    }

    /**
     * Hazelcast partition threads publish concurrently, so every event must be handled even when
     * several producers claim a slot at the same time or wait together for a full ring buffer.
     */
    @Test
    void testConcurrentProducers() throws Exception {
        FS = FileSystem.get(CONF);
        int producerCount = 8;
        // More events than the ring buffer holds, so that producers also block on a full buffer.
        int eventsPerProducer = 500;
        WALDisruptor disruptor =
                new WALDisruptor(
                        FS,
                        FileConfiguration.HDFS,
                        FILEPATH + "concurrent/",
                        new ProtoStuffSerializer());
        Map<Long, RequestFuture> futures = new ConcurrentHashMap<>();
        ExecutorService producers = Executors.newFixedThreadPool(producerCount);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> tasks = new ArrayList<>();
            for (int p = 0; p < producerCount; p++) {
                String producer = "producer" + p;
                tasks.add(
                        producers.submit(
                                () -> {
                                    start.await();
                                    for (int i = 0; i < eventsPerProducer; i++) {
                                        IMapFileData data =
                                                IMapFileData.builder()
                                                        .deleted(false)
                                                        .key((producer + "-key" + i).getBytes())
                                                        .keyClassName(String.class.getName())
                                                        .value(("value" + i).getBytes())
                                                        .valueClassName(String.class.getName())
                                                        .timestamp(System.nanoTime())
                                                        .build();
                                        long requestId = RequestFutureCache.getRequestId();
                                        RequestFuture future = new RequestFuture();
                                        futures.put(requestId, future);
                                        RequestFutureCache.put(requestId, future);
                                        disruptor.tryAppendPublish(data, requestId);
                                    }
                                    return null;
                                }));
            }
            start.countDown();

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            for (Future<?> task : tasks) {
                task.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            }
            // A lost event is never handled, so its request is never acknowledged.
            int acknowledged = 0;
            for (RequestFuture future : futures.values()) {
                if (future.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                    acknowledged++;
                }
            }
            Assertions.assertEquals(
                    producerCount * eventsPerProducer,
                    acknowledged,
                    "Every concurrently published event must be acknowledged");
        } finally {
            producers.shutdownNow();
            futures.keySet().forEach(RequestFutureCache::remove);
            disruptor.close();
        }
    }

    @AfterAll
    public static void afterAll() throws IOException {
        Assertions.assertTrue(FS.delete(new Path(FILEPATH), true));
    }
}
