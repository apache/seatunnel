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
import java.util.Deque;
import java.util.List;
import java.util.Map;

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

        long baseMs = 1_000_000_000_000L;
        long queueId = 101L;
        invokeUpdate(store, baseMs, newJobAggWithQueuePutBlockedNs(queueId, 1_000L));
        Assertions.assertEquals(0L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));

        invokeUpdate(store, baseMs + 5000L, newJobAggWithQueuePutBlockedNs(queueId, 3_500L));
        Assertions.assertEquals(2_500L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));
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

        Deque<?> buckets = getField(store, "buckets", Deque.class);
        Object first = buckets.peekFirst();
        Assertions.assertNotNull(first);
        long firstStartMs = getField(first, "bucketStartMs", long.class);
        Assertions.assertTrue(
                firstStartMs >= expireBeforeMs,
                "oldest bucket should not be older than retention window");
        Assertions.assertEquals(4, buckets.size());
    }

    @Test
    public void testCurrentBucketSurvivesShortRetentionWindow() throws Exception {
        long bucketMs = 120_000L;
        long baseMs = (1_000_000_000_000L / bucketMs) * bucketMs;
        Object store = newJobStore(bucketMs, 1);
        long queueId = 101L;
        long vertexId = 202L;

        for (int i = 0; i <= 13; i++) {
            Object jobAgg = newJobAgg();
            invokeAggAdd(getField(jobAgg, "queuePutBlockedNs", Object.class), queueId, i * 100L);
            invokeAggAdd(getField(jobAgg, "sourceReadNs", Object.class), vertexId, i * 100L);
            invokeUpdate(store, baseMs + i * 5_000L, jobAgg);
        }

        Deque<?> buckets = getField(store, "buckets", Deque.class);
        Assertions.assertEquals(1, buckets.size());
        Assertions.assertEquals(1_300L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));
        Assertions.assertEquals(1_300L, latestVertexBucketLong(store, vertexId, "sourceReadNs"));
        assertSingleBucketResponse(store, 60_000L, baseMs + 65_000L, baseMs, 1_300L);

        Object nextJobAgg = newJobAgg();
        invokeAggAdd(getField(nextJobAgg, "queuePutBlockedNs", Object.class), queueId, 1_400L);
        invokeAggAdd(getField(nextJobAgg, "sourceReadNs", Object.class), vertexId, 1_400L);
        invokeUpdate(store, baseMs + 70_000L, nextJobAgg);
        Assertions.assertEquals(1_400L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));
        Assertions.assertEquals(1_400L, latestVertexBucketLong(store, vertexId, "sourceReadNs"));

        for (int i = 15; i <= 23; i++) {
            Object jobAgg = newJobAgg();
            invokeAggAdd(getField(jobAgg, "queuePutBlockedNs", Object.class), queueId, i * 100L);
            invokeAggAdd(getField(jobAgg, "sourceReadNs", Object.class), vertexId, i * 100L);
            invokeUpdate(store, baseMs + i * 5_000L, jobAgg);
        }
        Assertions.assertEquals(2_300L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));
        Assertions.assertEquals(2_300L, latestVertexBucketLong(store, vertexId, "sourceReadNs"));

        Object newBucketJobAgg = newJobAgg();
        invokeAggAdd(getField(newBucketJobAgg, "queuePutBlockedNs", Object.class), queueId, 2_400L);
        invokeAggAdd(getField(newBucketJobAgg, "sourceReadNs", Object.class), vertexId, 2_400L);
        invokeUpdate(store, baseMs + bucketMs, newBucketJobAgg);

        Assertions.assertEquals(1, buckets.size());
        Object latestBucket = buckets.peekLast();
        Assertions.assertEquals(
                baseMs + bucketMs, getField(latestBucket, "bucketStartMs", long.class));
        Assertions.assertEquals(100L, latestEdgeBucketLong(store, queueId, "emitBlockedNs"));
        Assertions.assertEquals(100L, latestVertexBucketLong(store, vertexId, "sourceReadNs"));
    }

    @Test
    public void testQueryExcludesHistoricalBucketStartingBeforeWindow() throws Exception {
        Object store = newJobStore(5_000L, 3);
        for (int i = 0; i <= 2; i++) {
            Object jobAgg = newJobAggWithSourceReadNs(202L, i * 100L);
            invokeAggAdd(getField(jobAgg, "queuePutBlockedNs", Object.class), 101L, i * 100L);
            invokeUpdate(store, i * 5_000L, jobAgg);
        }

        // The completed [5s, 10s) bucket starts before the 7s query boundary.
        assertSingleBucketResponse(store, 5_000L, 12_000L, 10_000L, 100L);
    }

    private static void assertSingleBucketResponse(
            Object store, long windowMs, long nowMs, long expectedStartMs, long expectedDelta)
            throws Exception {
        Method edgesResponse =
                store.getClass().getDeclaredMethod("toEdgesResponse", long.class, long.class);
        edgesResponse.setAccessible(true);
        Map<?, ?> edges = (Map<?, ?>) edgesResponse.invoke(store, windowMs, nowMs);
        Method verticesResponse =
                store.getClass().getDeclaredMethod("toVerticesResponse", long.class, long.class);
        verticesResponse.setAccessible(true);
        Map<?, ?> vertices = (Map<?, ?>) verticesResponse.invoke(store, windowMs, nowMs);

        Map<?, ?> edge = singlePoint(edges.get("edges"));
        Map<?, ?> vertex = singlePoint(vertices.get("vertices"));
        Assertions.assertEquals(expectedStartMs, edge.get("ts"));
        Assertions.assertEquals(expectedStartMs, vertex.get("ts"));
        Assertions.assertEquals(expectedDelta, edge.get("emitBlockedNs"));
        Assertions.assertEquals(expectedDelta, vertex.get("sourceReadNs"));
    }

    private static Map<?, ?> singlePoint(Object series) {
        List<?> entries = (List<?>) series;
        Assertions.assertEquals(1, entries.size());
        List<?> points = (List<?>) ((Map<?, ?>) entries.get(0)).get("points");
        Assertions.assertEquals(1, points.size());
        return (Map<?, ?>) points.get(0);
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
        Deque<?> buckets = getField(store, "buckets", Deque.class);
        Object lastBucket = buckets.peekLast();
        Assertions.assertNotNull(lastBucket);
        Map<?, ?> vertices = getField(lastBucket, "vertices", Map.class);
        Object vertexBucket = vertices.get(vertexId);
        Assertions.assertNotNull(vertexBucket);
        return getField(vertexBucket, field, long.class);
    }

    private static long latestEdgeBucketLong(Object store, long queueId, String field)
            throws Exception {
        Deque<?> buckets = getField(store, "buckets", Deque.class);
        Object lastBucket = buckets.peekLast();
        Assertions.assertNotNull(lastBucket);
        Map<?, ?> edges = getField(lastBucket, "edges", Map.class);
        Object edgeBucket = edges.get(queueId);
        Assertions.assertNotNull(edgeBucket);
        return getField(edgeBucket, field, long.class);
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(Object target, String field, Class<T> type) throws Exception {
        Field f = target.getClass().getDeclaredField(field);
        f.setAccessible(true);
        return (T) f.get(target);
    }
}
