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

package org.apache.seatunnel.engine.server;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.metrics.LongGauge;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class SeaTunnelHealthMonitorTest
        extends AbstractSeaTunnelServerTest<SeaTunnelHealthMonitorTest> {

    /**
     * Verifies that the percentage formatter always uses {@link Locale#ROOT} so the rendered output
     * is stable regardless of the JVM default locale. Some locales (e.g. {@code de_DE}) would
     * otherwise produce {@code 12,34} instead of {@code 12.34}.
     */
    @Test
    public void testPercentageStringIsLocaleStable() throws Exception {
        Method method =
                SeaTunnelHealthMonitor.class.getDeclaredMethod("percentageString", double.class);
        method.setAccessible(true);

        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.GERMANY);
            String result = (String) method.invoke(null, 12.345);
            Assertions.assertEquals("12.35%", result);
        } finally {
            Locale.setDefault(previous);
        }
    }

    /** Verifies that the number-to-unit formatter always uses {@link Locale#ROOT}. */
    @Test
    public void testNumberToUnitIsLocaleStable() throws Exception {
        Method method = SeaTunnelHealthMonitor.class.getDeclaredMethod("numberToUnit", long.class);
        method.setAccessible(true);

        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.GERMANY);
            String result = (String) method.invoke(null, 2L * 1024 * 1024);
            Assertions.assertEquals("2.0M", result);
        } finally {
            Locale.setDefault(previous);
        }
    }

    @Test
    public void testConcurrentRenderWaitsForTheActiveReport() throws Exception {
        SeaTunnelHealthMonitor.SeaTunnelHealthMetrics metrics =
                server.getSeaTunnelHealthMonitor().getHealthMetrics();

        CountDownLatch firstSampleRead = new CountDownLatch(1);
        CountDownLatch releaseFirstSample = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        LongGauge blockingGauge = Mockito.mock(LongGauge.class);
        Mockito.when(blockingGauge.read())
                .thenAnswer(
                        invocation -> {
                            if (reads.getAndIncrement() == 0) {
                                firstSampleRead.countDown();
                                releaseFirstSample.await(30, TimeUnit.SECONDS);
                            }
                            return 1L;
                        });

        Field field = metrics.getClass().getDeclaredField("runtimeUsedMemory");
        field.setAccessible(true);
        LongGauge original = (LongGauge) field.get(metrics);
        field.set(metrics, blockingGauge);

        Thread first = new Thread(() -> metrics.render(), "health-render-first");
        Thread second = new Thread(() -> metrics.render(), "health-render-second");
        try {
            first.start();
            Assertions.assertTrue(
                    firstSampleRead.await(10, TimeUnit.SECONDS),
                    "The first render did not reach the sampled heap gauge");

            second.start();
            Assertions.assertTrue(
                    awaitState(second, Thread.State.BLOCKED, 10, TimeUnit.SECONDS),
                    "A concurrent render must wait for the active report's monitor");
        } finally {
            releaseFirstSample.countDown();
            first.join(TimeUnit.SECONDS.toMillis(30));
            second.join(TimeUnit.SECONDS.toMillis(30));
            field.set(metrics, original);
        }

        Assertions.assertFalse(first.isAlive(), "The first render did not finish");
        Assertions.assertFalse(second.isAlive(), "The blocked render did not finish");
    }

    private static boolean awaitState(
            Thread thread, Thread.State state, long timeout, TimeUnit unit)
            throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (thread.getState() == state) {
                return true;
            }
            if (!thread.isAlive()) {
                return false;
            }
            Thread.sleep(1);
        }
        return thread.getState() == state;
    }
}
