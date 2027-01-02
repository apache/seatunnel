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

package org.apache.seatunnel.lineage;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link LineageRuntime#emit} contains ordinary lineage failures at the shared engine seam. These
 * assertions cover the case a backend-resolution failure exercises, since a bad {@code
 * openlineage_transport} value or an incomplete deployment must degrade to a logged warning rather
 * than propagate into the job that lineage reporting is only supposed to observe.
 */
class LineageRuntimeTest {

    @Test
    void doesNothingWhenDisabled() {
        LineageConfig config =
                LineageConfig.resolve(
                        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());

        assertDoesNotThrow(() -> LineageRuntime.emit(config, event()));
    }

    @Test
    void logsAWarningInsteadOfThrowingWhenTheTransportCannotBeResolved() {
        Map<String, Object> job = new HashMap<>();
        job.put(LineageConfig.ENABLED, true);
        job.put(LineageConfig.TRANSPORT, "no-such-transport");
        LineageConfig config =
                LineageConfig.resolve(job, Collections.emptyMap(), Collections.emptyMap());

        Logger logger = (Logger) LogManager.getLogger(LineageRuntime.class);
        CapturingAppender appender = new CapturingAppender();
        Level originalLevel = logger.getLevel();
        boolean originalAdditive = logger.isAdditive();
        logger.addAppender(appender);
        logger.setLevel(Level.WARN);
        logger.setAdditive(false);
        appender.start();
        try {
            assertDoesNotThrow(() -> LineageRuntime.emit(config, event()));
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(originalLevel);
            logger.setAdditive(originalAdditive);
            appender.stop();
        }

        assertEquals(1, appender.events.size());
        assertEquals(Level.WARN, appender.events.get(0).getLevel());
        assertTrue(appender.events.get(0).getThrown() instanceof IllegalArgumentException);
    }

    @Test
    void propagatesVirtualMachineErrors() {
        LineageConfig config =
                LineageConfig.resolve(
                        Collections.singletonMap(LineageConfig.ENABLED, true),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        OutOfMemoryError error = new OutOfMemoryError("test");
        try (MockedStatic<LineageBackendLoader> loader = mockStatic(LineageBackendLoader.class)) {
            loader.when(() -> LineageBackendLoader.load(config)).thenThrow(error);
            assertSame(
                    error,
                    assertThrows(
                            OutOfMemoryError.class, () -> LineageRuntime.emit(config, event())));
        }
    }

    @Test
    void stopsTheEventSetAfterTheFirstFailedDelivery() throws Exception {
        LineageConfig config = enabledConfig(50, 0);
        LineageBackend backend = mock(LineageBackend.class);
        when(backend.tryEmit(any(), any())).thenReturn(false);
        try (MockedStatic<LineageBackendLoader> loader = mockStatic(LineageBackendLoader.class)) {
            loader.when(() -> LineageBackendLoader.load(config)).thenReturn(backend);
            LineageRuntime.emitEach(config, Arrays.asList(event(), event(), event()), null);
        }
        verify(backend, times(1)).tryEmit(any(), any());
    }

    @Test
    void skipsOutputsThatWouldStartAfterTheEventSetBudget() throws Exception {
        LineageConfig config = enabledConfig(50, 0);
        AtomicLong now = new AtomicLong(0L);
        LineageBackend backend = mock(LineageBackend.class);
        when(backend.tryEmit(any(), any()))
                .thenAnswer(
                        invocation -> {
                            now.addAndGet(LineageRuntime.eventSetBudgetNanos(config) + 1L);
                            return true;
                        });
        LineageRuntime.useClock(now::get);
        try (MockedStatic<LineageBackendLoader> loader = mockStatic(LineageBackendLoader.class)) {
            loader.when(() -> LineageBackendLoader.load(config)).thenReturn(backend);
            LineageRuntime.emitEach(config, Arrays.asList(event(), event(), event()), null);
        } finally {
            LineageRuntime.useClock(null);
        }
        verify(backend, times(1)).tryEmit(any(), any());
    }

    @Test
    void reportsThatADisabledEventWasNotDelivered() {
        LineageConfig config =
                LineageConfig.resolve(
                        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());
        assertFalse(LineageRuntime.emit(config, event()));
    }

    @Test
    void containsLinkageErrors() {
        LineageConfig config =
                LineageConfig.resolve(
                        Collections.singletonMap(LineageConfig.ENABLED, true),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        try (MockedStatic<LineageBackendLoader> loader = mockStatic(LineageBackendLoader.class)) {
            loader.when(() -> LineageBackendLoader.load(config))
                    .thenThrow(new NoClassDefFoundError("test"));
            assertDoesNotThrow(() -> LineageRuntime.emit(config, event()));
        }
    }

    private static LineageConfig enabledConfig(int timeoutMs, int retryTimes) {
        Map<String, Object> job = new HashMap<>();
        job.put(LineageConfig.ENABLED, true);
        job.put(LineageConfig.TIMEOUT_MS, timeoutMs);
        job.put(LineageConfig.RETRY_TIMES, retryTimes);
        job.put(LineageConfig.URL, "http://127.0.0.1:1");
        return LineageConfig.resolve(job, Collections.emptyMap(), Collections.emptyMap());
    }

    private static LineageEvent event() {
        return LineageEvent.builder()
                .runId(UUID.nameUUIDFromBytes("lineage-runtime-test".getBytes()))
                .eventTime(ZonedDateTime.now(ZoneOffset.UTC))
                .eventType(LineageEventType.START)
                .jobNamespace("seatunnel")
                .jobName("job")
                .producer("https://seatunnel.apache.org/")
                .build();
    }

    private static final class CapturingAppender extends AbstractAppender {
        private final List<LogEvent> events = new ArrayList<>();

        private CapturingAppender() {
            super("LineageRuntimeTest", null, PatternLayout.createDefaultLayout());
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }
    }
}
