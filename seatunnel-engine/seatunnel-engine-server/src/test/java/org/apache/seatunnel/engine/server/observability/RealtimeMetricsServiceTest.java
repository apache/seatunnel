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

import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.server.CoordinatorService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER;

public class RealtimeMetricsServiceTest {

    @Test
    public void testVertexDeltaCalculationUsesBaselineAndNeverNegativeOnReset() throws Exception {
        Object store = newJobStore(5000L, 3);

        long baseMs = alignedStart();
        poll(
                store,
                baseMs,
                vertexSample(
                        "member-a", "1/1/1", 10L, MetricNames.SOURCE_READ_NANOS, 1L, 100_000_000L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 1L, "sourceReadNs"));

        poll(
                store,
                baseMs + 5000L,
                vertexSample(
                        "member-a", "1/1/1", 10L, MetricNames.SOURCE_READ_NANOS, 1L, 150_000_000L));
        Assertions.assertEquals(50_000_000L, latestVertexBucketLong(store, 1L, "sourceReadNs"));

        // Simulate counter reset/rollback: current reading is smaller than last reading.
        poll(
                store,
                baseMs + 10_000L,
                vertexSample(
                        "member-a", "1/1/1", 10L, MetricNames.SOURCE_READ_NANOS, 1L, 10_000_000L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 1L, "sourceReadNs"));

        poll(
                store,
                baseMs + 15_000L,
                vertexSample(
                        "member-a", "1/1/1", 10L, MetricNames.SOURCE_READ_NANOS, 1L, 25_000_000L));
        Assertions.assertEquals(15_000_000L, latestVertexBucketLong(store, 1L, "sourceReadNs"));
    }

    @Test
    public void testReturningWorkerDoesNotReplaySinkRecordsAfterMissedPoll() throws Exception {
        // Case 1: Worker B misses poll 3 and returns idle at 200 (0 new records).
        long[] idleReturnActual = runTwoWorkerSinkScenario(200L);
        Assertions.assertArrayEquals(new long[] {0L, 300L, 0L, 0L}, idleReturnActual);

        // Case 2: Worker B misses poll 3 and returns at 205 (5 new records).
        long[] newRecordsActual = runTwoWorkerSinkScenario(205L);
        Assertions.assertArrayEquals(new long[] {0L, 300L, 0L, 5L}, newRecordsActual);
    }

    private static long[] runTwoWorkerSinkScenario(long workerBReturningCount) throws Exception {
        Object store = newJobStore(5000L, 3);
        long baseMs = alignedStart();
        long[] pollTimes = {baseMs, baseMs + 5000L, baseMs + 10_000L, baseMs + 15_000L};

        poll(
                store,
                pollTimes[0],
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 0L),
                vertexSample("member-b", "1/1/2", 20L, MetricNames.SINK_RECORDS_IN, 7L, 0L));
        poll(
                store,
                pollTimes[1],
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 100L),
                vertexSample("member-b", "1/1/2", 20L, MetricNames.SINK_RECORDS_IN, 7L, 200L));
        // Worker B misses poll 3.
        poll(
                store,
                pollTimes[2],
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 100L));
        // Worker B returns on poll 4.
        poll(
                store,
                pollTimes[3],
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 100L),
                vertexSample(
                        "member-b",
                        "1/1/2",
                        20L,
                        MetricNames.SINK_RECORDS_IN,
                        7L,
                        workerBReturningCount));

        List<Map<String, Object>> points = vertexPoints(store, 7L);
        Assertions.assertEquals(4, points.size());
        long[] actual = new long[4];
        for (int i = 0; i < 4; i++) {
            actual[i] = ((Number) points.get(i).get("sinkRecordsIn")).longValue();
        }
        return actual;
    }

    @Test
    public void testSameWorkerReplacementAndWorkerMigrationDoNotInheritOldBaseline()
            throws Exception {
        Object store = newJobStore(5000L, 3);
        long baseMs = alignedStart();

        poll(
                store,
                baseMs,
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 200L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        // Fresh attempt on the same worker, same taskGroupLocation, and reused taskId=10 with a new
        // executionId. Even with a higher counter value (250 > 200), it must invalidate the old
        // attempt's baseline and emit 0 delta instead of 50.
        poll(
                store,
                baseMs + 5000L,
                vertexSample(
                        "member-a", "1/1/1", 10L, "exec-2", MetricNames.SINK_RECORDS_IN, 7L, 250L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        Assertions.assertEquals(1, totalTrackedSubtasks(store));
        poll(
                store,
                baseMs + 10_000L,
                vertexSample(
                        "member-a", "1/1/1", 10L, "exec-2", MetricNames.SINK_RECORDS_IN, 7L, 265L));
        Assertions.assertEquals(15L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        // Fresh attempt under a new taskGroupLocation on the same worker also starts fresh.
        poll(
                store,
                baseMs + 15_000L,
                vertexSample(
                        "member-a", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 300L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        poll(
                store,
                baseMs + 20_000L,
                vertexSample(
                        "member-a", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 315L));
        Assertions.assertEquals(15L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        // In-place counter rollback within the same execution resets baseline to 30.
        poll(
                store,
                baseMs + 25_000L,
                vertexSample(
                        "member-a", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 30L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        poll(
                store,
                baseMs + 30_000L,
                vertexSample(
                        "member-a", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 45L));
        Assertions.assertEquals(15L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        // Migration to member-b with reused taskGroupLocation, taskId, and executionId starts
        // fresh.
        poll(
                store,
                baseMs + 35_000L,
                vertexSample(
                        "member-b", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 240L));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        poll(
                store,
                baseMs + 40_000L,
                vertexSample(
                        "member-b", "1/2/1", 10L, "exec-3", MetricNames.SINK_RECORDS_IN, 7L, 255L));
        Assertions.assertEquals(15L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
    }

    @Test
    public void testPerSubtaskBaselinesCleanedUpOnExpiryAndJobRemoval() throws Exception {
        Object store = newJobStore(5000L, 3);
        long baseMs = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(10);

        poll(
                store,
                baseMs,
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 100L),
                vertexSample("member-b", "1/1/2", 20L, MetricNames.SINK_RECORDS_IN, 7L, 200L));
        Assertions.assertEquals(2, totalTrackedSubtasks(store));

        // Advance beyond retentionMinutes (3 min) while only member-a keeps reporting;
        // stale member-b baseline must be evicted.
        long afterExpiryMs = baseMs + TimeUnit.MINUTES.toMillis(4);
        poll(
                store,
                afterExpiryMs,
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 125L));
        // member-a's prior baseline also expired before this poll, so it starts fresh (delta 0)
        // and only member-a remains tracked.
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        Assertions.assertEquals(1, totalTrackedSubtasks(store));

        // Empty polls beyond retention clear all remaining baselines.
        poll(store, afterExpiryMs + TimeUnit.MINUTES.toMillis(4));
        Assertions.assertEquals(0, totalTrackedSubtasks(store));

        // Verify job completion removes the JobStore and all per-subtask baselines.
        NodeEngineImpl nodeEngine = Mockito.mock(NodeEngineImpl.class);
        HazelcastInstance hz = Mockito.mock(HazelcastInstance.class);
        @SuppressWarnings("unchecked")
        IMap<Object, Object> runningJobs = Mockito.mock(IMap.class);
        CoordinatorService coordinatorService = Mockito.mock(CoordinatorService.class);

        Mockito.when(nodeEngine.getHazelcastInstance()).thenReturn(hz);
        Mockito.when(hz.getMap(Constant.IMAP_RUNNING_JOB_INFO)).thenReturn(runningJobs);
        Mockito.when(runningJobs.keySet())
                .thenReturn(Collections.singleton(1L))
                .thenReturn(Collections.emptySet());

        Map<String, Object> env = new HashMap<>();
        env.put("engine.observability.enabled", true);
        JobDAGInfo dagInfo =
                new JobDAGInfo(
                        1L,
                        env,
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null,
                        Collections.emptySet());
        Mockito.when(coordinatorService.getJobInfo(1L)).thenReturn(dagInfo);
        Mockito.when(
                        coordinatorService.getRunningJobRawMetrics(
                                Mockito.any(), Mockito.anyLong(), Mockito.any()))
                .thenReturn(
                        Collections.singletonList(
                                vertexSample(
                                        "member-a",
                                        "1/1/1",
                                        10L,
                                        MetricNames.SINK_RECORDS_IN,
                                        7L,
                                        50L)));

        RealtimeMetricsService service = new RealtimeMetricsService(nodeEngine, coordinatorService);
        try {
            Method collectOnce = RealtimeMetricsService.class.getDeclaredMethod("collectOnce");
            collectOnce.setAccessible(true);

            collectOnce.invoke(service);
            Map<?, ?> stores = getField(service, "jobStores", Map.class);
            Assertions.assertTrue(stores.containsKey(1L));
            Assertions.assertEquals(1, totalTrackedSubtasks(stores.get(1L)));

            collectOnce.invoke(service);
            Assertions.assertFalse(stores.containsKey(1L));
            Assertions.assertTrue(service.getJobVertices(1L, 60_000L).isEmpty());
        } finally {
            service.shutdown();
        }
    }

    @Test
    public void testAbsentIdentityTagsAreIgnoredForVertexCounters() throws Exception {
        Object store = newJobStore(5000L, 3);
        long baseMs = alignedStart();

        RawJobMetrics missingMember =
                rawMetric(null, "1/1/1", "10", "exec-1", MetricNames.SINK_RECORDS_IN + "#7", 100L);
        RawJobMetrics missingLocation =
                rawMetric(
                        "member-a", null, "10", "exec-1", MetricNames.SINK_RECORDS_IN + "#7", 100L);
        RawJobMetrics missingTaskId =
                rawMetric(
                        "member-a",
                        "1/1/1",
                        null,
                        "exec-1",
                        MetricNames.SINK_RECORDS_IN + "#7",
                        100L);
        RawJobMetrics valid =
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 50L);

        poll(store, baseMs, missingMember, missingLocation, missingTaskId, valid);
        Assertions.assertEquals(1, totalTrackedSubtasks(store));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        poll(
                store,
                baseMs + 5000L,
                missingMember,
                missingLocation,
                missingTaskId,
                vertexSample("member-a", "1/1/1", 10L, MetricNames.SINK_RECORDS_IN, 7L, 75L));
        Assertions.assertEquals(25L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        Assertions.assertEquals(1, totalTrackedSubtasks(store));
    }

    @Test
    public void testMixedWorkerSnapshotAcceptsLegacyWorkerWithoutExecutionIdAndResetsOnUpgrade()
            throws Exception {
        Object store = newJobStore(5000L, 3);
        long baseMs = alignedStart();

        // Mixed-version snapshot: worker A (older version) omits executionId while worker B emits
        // MetricTags.EXECUTION_ID. Both subtasks must be tracked rather than dropping worker A.
        poll(
                store,
                baseMs,
                rawMetric(
                        "member-legacy",
                        "1/1/1",
                        "10",
                        null,
                        MetricNames.SINK_RECORDS_IN + "#7",
                        100L),
                vertexSample(
                        "member-upgraded",
                        "1/1/2",
                        20L,
                        "exec-1",
                        MetricNames.SINK_RECORDS_IN,
                        7L,
                        200L));
        Assertions.assertEquals(2, totalTrackedSubtasks(store));
        Assertions.assertEquals(0L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));

        // Second poll adds deltas from both legacy (+25) and upgraded (+30) workers.
        poll(
                store,
                baseMs + 5000L,
                rawMetric(
                        "member-legacy",
                        "1/1/1",
                        "10",
                        null,
                        MetricNames.SINK_RECORDS_IN + "#7",
                        125L),
                vertexSample(
                        "member-upgraded",
                        "1/1/2",
                        20L,
                        "exec-1",
                        MetricNames.SINK_RECORDS_IN,
                        7L,
                        230L));
        Assertions.assertEquals(55L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        Assertions.assertEquals(2, totalTrackedSubtasks(store));

        // Once the legacy slot restarts on an upgraded worker and emits executionId="exec-2", its
        // baseline resets cleanly (0 delta from member-legacy even at higher count 500), while
        // member-upgraded contributes its +10 increment.
        poll(
                store,
                baseMs + 10_000L,
                vertexSample(
                        "member-legacy",
                        "1/1/1",
                        10L,
                        "exec-2",
                        MetricNames.SINK_RECORDS_IN,
                        7L,
                        500L),
                vertexSample(
                        "member-upgraded",
                        "1/1/2",
                        20L,
                        "exec-1",
                        MetricNames.SINK_RECORDS_IN,
                        7L,
                        240L));
        Assertions.assertEquals(10L, latestVertexBucketLong(store, 7L, "sinkRecordsIn"));
        Assertions.assertEquals(2, totalTrackedSubtasks(store));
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

    private static RawJobMetrics vertexSample(
            String member,
            String taskGroupLocation,
            long taskId,
            String metricBase,
            long vertexId,
            long value) {
        return vertexSample(
                member, taskGroupLocation, taskId, "exec-1", metricBase, vertexId, value);
    }

    private static RawJobMetrics vertexSample(
            String member,
            String taskGroupLocation,
            long taskId,
            String executionId,
            String metricBase,
            long vertexId,
            long value) {
        return rawMetric(
                member,
                taskGroupLocation,
                String.valueOf(taskId),
                executionId,
                metricBase + "#" + vertexId,
                value);
    }

    private static RawJobMetrics rawMetric(
            String member,
            String taskGroupLocation,
            String taskId,
            String executionId,
            String metricName,
            long value) {
        MetricDescriptor descriptor =
                DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withTag(MetricTags.JOB_ID, "1")
                        .withMetric(metricName);
        if (member != null) {
            descriptor = descriptor.withTag(MetricTags.MEMBER, member);
        }
        if (taskGroupLocation != null) {
            descriptor = descriptor.withTag(MetricTags.TASK_GROUP_LOCATION, taskGroupLocation);
        }
        if (taskId != null) {
            descriptor = descriptor.withTag(MetricTags.TASK_ID, taskId);
        }
        if (executionId != null) {
            descriptor = descriptor.withTag(MetricTags.EXECUTION_ID, executionId);
        }
        MetricsCompressor compressor = new MetricsCompressor();
        compressor.addLong(descriptor, value);
        return RawJobMetrics.of(compressor.getBlobAndReset());
    }

    private static void poll(Object store, long timeMs, RawJobMetrics... samples) throws Exception {
        Method aggregate =
                RealtimeMetricsService.class.getDeclaredMethod(
                        "aggregateRawMetrics", List.class, Set.class);
        aggregate.setAccessible(true);
        Map<?, ?> jobs =
                (Map<?, ?>)
                        aggregate.invoke(null, Arrays.asList(samples), Collections.singleton(1L));
        invokeUpdate(store, timeMs, jobs.get(1L));
    }

    private static long alignedStart() {
        return (System.currentTimeMillis() / 5000L) * 5000L - 40_000L;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> vertexPoints(Object store, long vertexId)
            throws Exception {
        Method read = store.getClass().getDeclaredMethod("toVerticesResponse", long.class);
        read.setAccessible(true);
        Map<String, Object> response = (Map<String, Object>) read.invoke(store, 120_000L);
        List<Map<String, Object>> vertices = (List<Map<String, Object>>) response.get("vertices");
        for (Map<String, Object> v : vertices) {
            if (((Number) v.get("vertexId")).longValue() == vertexId) {
                return (List<Map<String, Object>>) v.get("points");
            }
        }
        return new ArrayList<>();
    }

    private static int totalTrackedSubtasks(Object store) throws Exception {
        Map<?, ?> baselines = getField(store, "vertexBaselines", Map.class);
        int count = 0;
        for (Object inner : baselines.values()) {
            count += ((Map<?, ?>) inner).size();
        }
        return count;
    }

    private static Object newJobStore(long bucketMs, int retentionMinutes) throws Exception {
        Class<?> cls = Class.forName(RealtimeMetricsService.class.getName() + "$JobStore");
        Constructor<?> c = cls.getDeclaredConstructor(long.class, int.class);
        c.setAccessible(true);
        return c.newInstance(bucketMs, retentionMinutes);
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
