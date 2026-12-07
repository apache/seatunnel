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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class HazelcastConnectorJarRefCountStoreTest {
    @Test
    void serializesSharedUploadsAndRechecksCleanupCandidates() {
        Config config = new Config().setClusterName(UUID.randomUUID().toString());
        config.getNetworkConfig().setPort(0).getJoin().getMulticastConfig().setEnabled(false);
        HazelcastInstance member = Hazelcast.newHazelcastInstance(config);
        try {
            IMap<String, Long> counts = member.getMap("shared-archive-refs");
            HazelcastConnectorJarRefCountStore<String, Long> refs =
                    new HazelcastConnectorJarRefCountStore<>(
                            counts, Long::longValue, Long::valueOf);
            AtomicInteger files = new AtomicInteger();
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            refs.retain(
                                    "jar",
                                    () -> {
                                        throw new IllegalStateException();
                                    }));
            assertFalse(refs.contains("jar"));
            CompletableFuture.allOf(
                            IntStream.range(0, 8)
                                    .mapToObj(
                                            i ->
                                                    CompletableFuture.runAsync(
                                                            () ->
                                                                    refs.retain(
                                                                            "jar",
                                                                            files
                                                                                    ::incrementAndGet)))
                                    .toArray(CompletableFuture[]::new))
                    .join();
            assertEquals(1, files.get());
            assertEquals(8L, refs.totalReferences());
            IntStream.range(0, 9).forEach(i -> refs.release("jar"));
            assertEquals(List.of("jar"), refs.unusedKeys());
            assertTrue(refs.retainIfPresent("jar"));
            refs.deleteIfUnused(
                    "jar", () -> fail("Reacquired archive must survive a stale cleanup scan"));
            refs.release("jar");
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            refs.deleteIfUnused(
                                    "jar",
                                    () -> {
                                        throw new IllegalStateException();
                                    }));
            assertEquals(List.of("jar"), refs.unusedKeys());
            refs.deleteIfUnused("jar", files::decrementAndGet);
            assertFalse(refs.retainIfPresent("jar"));
            assertEquals(0, refs.size());
            assertEquals(0, files.get());
        } finally {
            member.shutdown();
        }
    }
}
