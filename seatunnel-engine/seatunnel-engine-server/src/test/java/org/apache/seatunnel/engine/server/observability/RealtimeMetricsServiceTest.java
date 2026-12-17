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

package org.apache.seatunnel.engine.server.observability;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;

public class RealtimeMetricsServiceTest {

    @Test
    public void testVertexDeltaCalculationUsesBaselineAndNeverNegativeOnReset() throws Exception {
        Object store = newJobStore(5000L, 3);

        long baseMs = 1_000_000_000_000L;
        invokeUpdate(store, baseMs, newJobAggWithSourceReadNs(1L, 100_000_000L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 1L, "sourceReadNs"));

        invokeUpdate(store, baseMs + 5000L, newJobAggWithSourceReadNs(1L, 150_000_000L));
        Assertions.assertEquals(50_000_000L, latestVertexBucketLong(store, 1L, "sourceReadNs"));

        // Simulate counter reset/rollback: current sum is smaller than last sum.
        invokeUpdate(store, baseMs + 10_000L, newJobAggWithSourceReadNs(1L, 10_000_000L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 1L, "sourceReadNs"));
    }

    @Test
    public void testEdgeDeltaCalculationUsesBaseline() throws Exception {
        Object store = newJobStore(5000L, 3);

        long baseMs = alignedStart();
        long queueId = 101L;
        invokeUpdate(store, baseMs, newJobAggWithQueuePutBlockedNs(queueId, 1_000L));
        Assertions.assertEquals(0L, edgePoints(store).get(0).get("emitBlockedNs"));

        invokeUpdate(store, baseMs + 5000L, newJobAggWithQueuePutBlockedNs(queueId, 3_500L));
        Assertions.assertEquals(2_500L, edgePoints(store).get(0).get("emitBlockedNs"));
    }

    @Test
    public void testBlockedTimeAcrossAlignedBuckets() throws Exception {
        long start = alignedStart();
        for (long bucketMs : new long[] {1000L, 5000L}) {
            Object store = newJobStore(bucketMs, 3);
            invokeUpdate(store, start, newJobAggWithQueuePutBlockedNs(101L, 0L));
            invokeUpdate(
                    store, start + 5000L, newJobAggWithQueuePutBlockedNs(101L, 2_000_000_000L));

            List<Map<String, Object>> points = edgePoints(store);
            Assertions.assertEquals(5000L / bucketMs, points.size());
            long total = 0L;
            for (int i = 0; i < points.size(); i++) {
                Map<String, Object> point = points.get(i);
                Assertions.assertEquals(start + i * bucketMs, point.get("ts"));
                Assertions.assertEquals(0.4D, point.get("bpRatio"));
                Assertions.assertEquals(bucketMs * 400_000L, point.get("emitBlockedNs"));
                total += (long) point.get("emitBlockedNs");
            }
            Assertions.assertEquals(2_000_000_000L, total);
        }
    }

    @Test
    public void testDelayedPollAccumulatesPartialBucketsWithoutLosingRemainder() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        invokeUpdate(store, start + 750L, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, start + 2250L, newJobAggWithQueuePutBlockedNs(101L, 600_000_001L));
        invokeUpdate(store, start + 3000L, newJobAggWithQueuePutBlockedNs(101L, 900_000_001L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(3, points.size());
        Assertions.assertEquals(100_000_000L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(400_000_000L, points.get(1).get("emitBlockedNs"));
        Assertions.assertEquals(400_000_001L, points.get(2).get("emitBlockedNs"));
        Assertions.assertEquals(0.400000001D, points.get(2).get("bpRatio"));
    }

    @Test
    public void testMissingCounterDoesNotResetBaselineOrOverwriteQueueGauges() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        Object initial = newJobAggWithQueuePutBlockedNs(101L, 7_000_000_000L);
        invokeAggAdd(getField(initial, "queueSize", Object.class), 101L, 4L);
        invokeUpdate(store, start, initial);
        Object gaugesOnly = newJobAgg();
        invokeAggAdd(getField(gaugesOnly, "queueSize", Object.class), 101L, 8L);
        invokeUpdate(store, start + 1250L, gaugesOnly);
        invokeUpdate(store, start + 4000L, newJobAggWithQueuePutBlockedNs(101L, 11_000_000_000L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(4, points.size());
        Assertions.assertEquals(4L, points.get(0).get("queueSize"));
        Assertions.assertEquals(8L, points.get(1).get("queueSize"));
        Assertions.assertEquals(8L, points.get(2).get("queueSize"));
        for (Map<String, Object> point : points) {
            Assertions.assertEquals(1_000_000_000L, point.get("emitBlockedNs"));
            Assertions.assertEquals(1D, point.get("bpRatio"));
        }
    }

    @Test
    public void testLongPollGapOnlyRetainsItsShareOfBlockedTime() throws Exception {
        Object store = newJobStore(1000L, 1);
        long end = alignedStart();
        // One hour at 100% backpressure would overflow deltaNs * offsetMs in a long.
        invokeUpdate(store, end - 3_600_000L, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, end, newJobAggWithQueuePutBlockedNs(101L, 3_600_000_000_000L));

        NavigableMap<?, ?> buckets = getField(store, "buckets", NavigableMap.class);
        Assertions.assertEquals(end - 60_000L, buckets.firstKey());
        Assertions.assertEquals(61, buckets.size());
        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertFalse(points.isEmpty());
        for (Map<String, Object> point : points) {
            Assertions.assertEquals(1_000_000_000L, point.get("emitBlockedNs"));
            Assertions.assertEquals(1D, point.get("bpRatio"));
        }
    }

    @Test
    public void testFrequentPollsAccumulateWithinDefaultBucket() throws Exception {
        Object store = newJobStore(5000L, 3);
        long start = alignedStart();
        for (int i = 0; i <= 5; i++) {
            invokeUpdate(
                    store,
                    start + i * 1000L,
                    newJobAggWithQueuePutBlockedNs(101L, i * 400_000_000L));
        }
        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(1, points.size());
        Assertions.assertEquals(2_000_000_000L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(0.4D, points.get(0).get("bpRatio"));
    }

    @Test
    public void testLateWaitCarriesForwardWithoutChangingEarlierBuckets() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        invokeUpdate(store, start, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, start + 1000L, newJobAggWithQueuePutBlockedNs(101L, 0L));
        // The producer finishes a wait that began before the preceding poll.
        invokeUpdate(store, start + 3000L, newJobAggWithQueuePutBlockedNs(101L, 2_010_000_000L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(3, points.size());
        Assertions.assertEquals(0L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(1D, points.get(1).get("bpRatio"));
        Assertions.assertEquals(1D, points.get(2).get("bpRatio"));

        // Another full interval leaves no room for the pending 10 ms.
        invokeUpdate(store, start + 4000L, newJobAggWithQueuePutBlockedNs(101L, 3_010_000_000L));
        invokeUpdate(store, start + 5000L, newJobAggWithQueuePutBlockedNs(101L, 3_020_000_000L));
        invokeUpdate(store, start + 6000L, newJobAggWithQueuePutBlockedNs(101L, 3_020_000_000L));
        points = edgePoints(store);
        Assertions.assertEquals(0L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(1D, points.get(3).get("bpRatio"));
        Assertions.assertEquals(20_000_000L, points.get(4).get("emitBlockedNs"));
        Assertions.assertEquals(0L, points.get(5).get("emitBlockedNs"));
    }

    @Test
    public void testPartialBucketsUseActualElapsedCapacity() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        invokeUpdate(store, start + 750L, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, start + 1250L, newJobAggWithQueuePutBlockedNs(101L, 600_000_000L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(250_000_000L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(250_000_000L, points.get(1).get("emitBlockedNs"));

        invokeUpdate(store, start + 2000L, newJobAggWithQueuePutBlockedNs(101L, 600_000_000L));
        points = edgePoints(store);
        Assertions.assertEquals(250_000_000L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(350_000_000L, points.get(1).get("emitBlockedNs"));
    }

    @Test
    public void testCounterResetDiscardsPendingTime() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        invokeUpdate(store, start, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, start + 1000L, newJobAggWithQueuePutBlockedNs(101L, 1_010_000_000L));
        invokeUpdate(store, start + 2000L, newJobAggWithQueuePutBlockedNs(101L, 0L));
        invokeUpdate(store, start + 3000L, newJobAggWithQueuePutBlockedNs(101L, 20_000_000L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(20_000_000L, points.get(points.size() - 1).get("emitBlockedNs"));
    }

    @Test
    public void testCounterResetStartsANewInterval() throws Exception {
        Object store = newJobStore(1000L, 3);
        long start = alignedStart();
        invokeUpdate(store, start, newJobAggWithQueuePutBlockedNs(101L, 5_000_000_000L));
        invokeUpdate(store, start + 2000L, newJobAggWithQueuePutBlockedNs(101L, 10L));
        invokeUpdate(store, start + 3000L, newJobAggWithQueuePutBlockedNs(101L, 100_000_010L));

        List<Map<String, Object>> points = edgePoints(store);
        Assertions.assertEquals(0L, points.get(0).get("emitBlockedNs"));
        Assertions.assertEquals(0.1D, points.get(points.size() - 1).get("bpRatio"));
    }

    private static long alignedStart() {
        return (System.currentTimeMillis() / 5000L) * 5000L - 10_000L;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> edgePoints(Object store) throws Exception {
        Method read = store.getClass().getDeclaredMethod("toEdgesResponse", long.class);
        read.setAccessible(true);
        Map<String, Object> response = (Map<String, Object>) read.invoke(store, 60_000L);
        List<Map<String, Object>> edges = (List<Map<String, Object>>) response.get("edges");
        Assertions.assertEquals(1, edges.size());
        return (List<Map<String, Object>>) edges.get(0).get("points");
    }

    @Test
    public void testBucketEvictionRemovesExpiredBuckets() throws Exception {
        Object store = newJobStore(5000L, 3);

        long baseMs = 1_000_000_000_000L;
        // Create buckets at 0, 1, 2, 3, 4, 5 minutes.
        for (int i = 0; i <= 5; i++) {
            invokeUpdate(store, baseMs + i * 60_000L, null);
        }

        long nowMs = baseMs + 5 * 60_000L;
        long expireBeforeMs = nowMs - 3L * 60_000L;

        NavigableMap<?, ?> buckets = getField(store, "buckets", NavigableMap.class);
        long firstStartMs = (long) buckets.firstKey();
        Assertions.assertTrue(
                firstStartMs >= expireBeforeMs,
                "oldest bucket should not be older than retention window");
        Assertions.assertEquals(4, buckets.size());
    }

    private static Object newJobStore(long bucketMs, int retentionMinutes) throws Exception {
        Class<?> cls = Class.forName(RealtimeMetricsService.class.getName() + "$JobStore");
        Constructor<?> c = cls.getDeclaredConstructor(long.class, int.class);
        c.setAccessible(true);
        return c.newInstance(bucketMs, retentionMinutes);
    }

    private static Object newJobAggWithSourceReadNs(long vertexId, long sum) throws Exception {
        Object jobAgg = newJobAgg();
        Object aggById = getField(jobAgg, "sourceReadNs", Object.class);
        invokeAggAdd(aggById, vertexId, sum);
        return jobAgg;
    }

    private static Object newJobAggWithQueuePutBlockedNs(long queueId, long sum) throws Exception {
        Object jobAgg = newJobAgg();
        Object aggById = getField(jobAgg, "queuePutBlockedNs", Object.class);
        invokeAggAdd(aggById, queueId, sum);
        return jobAgg;
    }

    private static Object newJobAgg() throws Exception {
        Class<?> cls = Class.forName(RealtimeMetricsService.class.getName() + "$JobAgg");
        Constructor<?> c = cls.getDeclaredConstructor();
        c.setAccessible(true);
        return c.newInstance();
    }

    private static void invokeUpdate(Object store, long nowMs, Object jobAgg) throws Exception {
        Method m = store.getClass().getDeclaredMethod("update", long.class, jobAggParamClass());
        m.setAccessible(true);
        m.invoke(store, nowMs, jobAgg);
    }

    private static Class<?> jobAggParamClass() throws Exception {
        return Class.forName(RealtimeMetricsService.class.getName() + "$JobAgg");
    }

    private static void invokeAggAdd(Object aggById, long id, long value) throws Exception {
        Method add = aggById.getClass().getDeclaredMethod("add", long.class, long.class);
        add.setAccessible(true);
        add.invoke(aggById, id, value);
    }

    private static long latestVertexBucketLong(Object store, long vertexId, String field)
            throws Exception {
        NavigableMap<?, ?> buckets = getField(store, "buckets", NavigableMap.class);
        Object lastBucket = buckets.lastEntry().getValue();
        Assertions.assertNotNull(lastBucket);
        Map<?, ?> vertices = getField(lastBucket, "vertices", Map.class);
        Object vertexBucket = vertices.get(vertexId);
        Assertions.assertNotNull(vertexBucket);
        return getField(vertexBucket, field, long.class);
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String field, Class<T> type) throws Exception {
        Field f = target.getClass().getDeclaredField(field);
        f.setAccessible(true);
        return (T) f.get(target);
    }
}
