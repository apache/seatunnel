/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sls.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.sls.config.SlsBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.sls.config.SlsSourceOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class SlsSourceSplitEnumeratorTest {

    @Test
    void testCloseShutsDownDynamicDiscoveryResources() throws Exception {
        SlsSourceSplitEnumerator enumerator = createEnumerator(60_000L);
        enumerator.open();

        ScheduledExecutorService executor = getField(enumerator, "executor");
        ScheduledFuture<?> scheduledFuture = getField(enumerator, "scheduledFuture");
        Assertions.assertNotNull(executor);
        Assertions.assertNotNull(scheduledFuture);
        Assertions.assertFalse(executor.isShutdown());
        Assertions.assertFalse(scheduledFuture.isCancelled());

        enumerator.close();

        Assertions.assertTrue(executor.isShutdown());
        Assertions.assertTrue(scheduledFuture.isCancelled());
        // close() must be idempotent
        Assertions.assertDoesNotThrow(enumerator::close);
    }

    @Test
    void testCloseWithoutDynamicDiscoveryIsNullSafe() throws Exception {
        SlsSourceSplitEnumerator neverOpened = createEnumerator(-1L);
        Assertions.assertDoesNotThrow(neverOpened::close);

        SlsSourceSplitEnumerator disabledDiscovery = createEnumerator(-1L);
        disabledDiscovery.open();
        Assertions.assertNull(getField(disabledDiscovery, "executor"));
        Assertions.assertNull(getField(disabledDiscovery, "scheduledFuture"));
        Assertions.assertDoesNotThrow(disabledDiscovery::close);
    }

    @Test
    void testRepeatedOpenDoesNotLeakPreviousExecutor() throws Exception {
        SlsSourceSplitEnumerator enumerator = createEnumerator(60_000L);
        try {
            enumerator.open();
            ScheduledExecutorService firstExecutor = getField(enumerator, "executor");
            ScheduledFuture<?> firstFuture = getField(enumerator, "scheduledFuture");
            Assertions.assertNotNull(firstExecutor);

            enumerator.open();
            ScheduledExecutorService secondExecutor = getField(enumerator, "executor");

            Assertions.assertTrue(firstExecutor.isShutdown());
            Assertions.assertTrue(firstFuture.isCancelled());
            Assertions.assertNotNull(secondExecutor);
            Assertions.assertNotSame(firstExecutor, secondExecutor);
            Assertions.assertFalse(secondExecutor.isShutdown());
        } finally {
            enumerator.close();
        }
    }

    @Test
    void testCloseCancelsFutureAndShutsDownExecutor() throws Exception {
        SlsSourceSplitEnumerator enumerator = createEnumerator(60_000L);
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        ScheduledFuture<?> scheduledFuture = mock(ScheduledFuture.class);
        setField(enumerator, "executor", executor);
        setField(enumerator, "scheduledFuture", scheduledFuture);

        enumerator.close();

        verify(scheduledFuture).cancel(true);
        verify(executor).shutdownNow();
    }

    private static SlsSourceSplitEnumerator createEnumerator(long discoveryIntervalMillis) {
        Map<String, Object> config = new HashMap<>();
        config.put(SlsBaseOptions.ENDPOINT.key(), "cn-hangzhou.log.aliyuncs.com");
        config.put(SlsBaseOptions.PROJECT.key(), "seatunnel-project");
        config.put(SlsBaseOptions.LOGSTORE.key(), "seatunnel-logstore");
        config.put(SlsBaseOptions.ACCESS_KEY_ID.key(), "access-key-id");
        config.put(SlsBaseOptions.ACCESS_KEY_SECRET.key(), "access-key-secret");
        config.put(
                SlsSourceOptions.KEY_PARTITION_DISCOVERY_INTERVAL_MILLIS.key(),
                discoveryIntervalMillis);
        SlsSourceConfig sourceConfig = new SlsSourceConfig(ReadonlyConfig.fromMap(config));
        SourceSplitEnumerator.Context<SlsSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        return new SlsSourceSplitEnumerator(sourceConfig, context);
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(SlsSourceSplitEnumerator enumerator, String fieldName)
            throws Exception {
        Field field = SlsSourceSplitEnumerator.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(enumerator);
    }

    private static void setField(
            SlsSourceSplitEnumerator enumerator, String fieldName, Object value) throws Exception {
        Field field = SlsSourceSplitEnumerator.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(enumerator, value);
    }
}
