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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.metrics.ClusterMetricCollector;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberObservationProtocol.Operation;
import org.apache.seatunnel.engine.protocol.MetricSample;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.WorkerMetricQueries;

import lombok.AllArgsConstructor;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Scrapes task metrics from their owners, retaining exact integer values and floating-point bits.
 */
@AllArgsConstructor
final class MemberMetricQueries implements WorkerMetricQueries {
    private static final int SAMPLE_FORMAT = 0x5a4d3100; // ZM1
    private final MemberObservabilityGateway gateway;
    private final EngineMember member;
    private final Predicate<MemberEndpoint> supportsFrames;
    private final WorkerMetricQueries legacy;

    @Override
    public Future<RawJobMetrics> jobs(MemberEndpoint worker, Set<Long> ids, String[] prefixes) {
        if (!present(worker)) {
            return CompletableFuture.completedFuture(null);
        }
        if (!supportsFrames.test(worker)) {
            return legacy.jobs(worker, ids, prefixes);
        }
        return fetch(worker, Operation.WORKER_JOBS, new Selection(ids, prefixes, null));
    }

    @Override
    public Future<RawJobMetrics> taskGroups(MemberEndpoint worker, List<TaskGroupLocation> groups) {
        if (!present(worker)) {
            return CompletableFuture.completedFuture(null);
        }
        if (!supportsFrames.test(worker)) {
            return legacy.taskGroups(worker, groups);
        }
        return fetch(
                worker,
                Operation.WORKER_GROUPS,
                new Selection(
                        null,
                        null,
                        groups.stream()
                                .map(TaskGroupLocation::toString)
                                .collect(Collectors.toSet())));
    }

    private boolean present(MemberEndpoint target) {
        return target != null && member.getClusterBackend().memberEndpoints().contains(target);
    }

    private Future<RawJobMetrics> fetch(MemberEndpoint worker, Operation op, Selection selection) {
        return gateway.requestJson(worker, op, selection)
                .thenApply(
                        json -> {
                            byte[] data = json.getBytes(StandardCharsets.UTF_8);
                            return RawJobMetrics.of(
                                    ByteBuffer.allocate(Integer.BYTES + data.length)
                                            .putInt(SAMPLE_FORMAT)
                                            .put(data)
                                            .array());
                        });
    }

    @Override
    public void read(byte[] data, MetricSample.Receiver receiver) {
        if (data.length < Integer.BYTES || ByteBuffer.wrap(data).getInt() != SAMPLE_FORMAT) {
            if (legacy == null) {
                throw new IllegalArgumentException("Unsupported member metric format");
            }
            legacy.read(data, receiver);
            return;
        }
        String json =
                new String(
                        data, Integer.BYTES, data.length - Integer.BYTES, StandardCharsets.UTF_8);
        for (Sample sample : MemberObservabilityGateway.JSON.fromJson(json, Sample[].class)) {
            if (sample.floating) {
                receiver.consumeDouble(sample, Double.longBitsToDouble(sample.bits));
            } else {
                receiver.consumeLong(sample, sample.bits);
            }
        }
    }

    static List<Sample> capture(EngineMember member, Operation op, String body) {
        MemberEndpoint coordinator = member.getClusterBackend().coordinatorEndpoint();
        if (coordinator == null) {
            throw member.getClusterBackend()
                    .coordinatorUnavailable("Coordinator is unavailable for metric collection");
        }
        MemberRpcCaller.require(
                coordinator, member.getClusterBackend().rpcCertificateFingerprint(coordinator));
        Selection query = MemberObservabilityGateway.JSON.fromJson(body, Selection.class);
        BiPredicate<String, Map<String, String>> select =
                op == Operation.WORKER_GROUPS
                        ? (name, tags) ->
                                query.groups.contains(tags.get(MetricTags.TASK_GROUP_LOCATION))
                        : (name, tags) -> query.matches(name, tags.get(MetricTags.JOB_ID));
        List<Sample> values = new ArrayList<>();
        WorkerTaskExecutor worker = member.getTaskExecutionService();
        if (worker != null) {
            Map<String, String> tags = new HashMap<>(member.getMemberBindings().localMetricTags());
            tags.putIfAbsent(
                    MetricTags.ADDRESS, member.getClusterBackend().localEndpoint().toString());
            worker.collectMetrics(new Collector(values, tags, select));
        }
        return values;
    }

    @AllArgsConstructor
    private static final class Selection {
        Set<Long> jobIds;
        String[] prefixes;
        Set<String> groups;

        boolean matches(String name, String jobId) {
            if (jobId == null) {
                return false;
            }
            try {
                if (!jobIds.contains(Long.parseLong(jobId))) {
                    return false;
                }
            } catch (NumberFormatException invalidTag) {
                return false;
            }
            if (prefixes == null || prefixes.length == 0) {
                return true;
            }
            for (String prefix : prefixes) {
                if (prefix != null && name.startsWith(prefix)) {
                    return true;
                }
            }
            return false;
        }
    }

    @AllArgsConstructor
    private static final class Collector implements ClusterMetricCollector {
        private final List<Sample> samples;
        private final Map<String, String> tags;
        private final BiPredicate<String, Map<String, String>> matches;

        @Override
        public ClusterMetricCollector withTag(String key, String value) {
            Map<String, String> child = new HashMap<>(tags);
            child.put(key, value);
            return new Collector(samples, child, matches);
        }

        @Override
        public void collect(String name, String unit, long value) {
            add(name, unit, false, value);
        }

        @Override
        public void collect(String name, String unit, double value) {
            add(name, unit, true, Double.doubleToRawLongBits(value));
        }

        private void add(String name, String unit, boolean floating, long bits) {
            if (matches.test(name, tags)) {
                Map<String, String> dimensions = new HashMap<>(tags);
                if (unit != null) {
                    dimensions.put(MetricTags.UNIT, unit);
                }
                samples.add(new Sample(name, dimensions, floating, bits));
            }
        }
    }

    @AllArgsConstructor
    private static final class Sample implements MetricSample {
        String name;
        Map<String, String> dimensions;
        boolean floating;
        long bits;

        @Override
        public String name() {
            return name;
        }

        @Override
        public String tag(String key) {
            return dimensions.get(key);
        }

        @Override
        public Map<String, String> tags() {
            return new HashMap<>(dimensions);
        }
    }
}
