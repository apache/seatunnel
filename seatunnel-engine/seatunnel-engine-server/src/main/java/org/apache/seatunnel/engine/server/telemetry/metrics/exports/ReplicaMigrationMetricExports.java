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

package org.apache.seatunnel.engine.server.telemetry.metrics.exports;

import org.apache.seatunnel.engine.server.telemetry.metrics.AbstractCollector;

import com.hazelcast.instance.impl.Node;
import com.hazelcast.partition.MigrationListener;
import com.hazelcast.partition.MigrationState;
import com.hazelcast.partition.ReplicaMigrationEvent;
import io.prometheus.client.CounterMetricFamily;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Observes Hazelcast replica migration outcomes and exports counters for one member. */
public final class ReplicaMigrationMetricExports extends AbstractCollector
        implements MigrationListener {

    private final OutcomeCounters success = new OutcomeCounters();
    private final OutcomeCounters failure = new OutcomeCounters();

    public ReplicaMigrationMetricExports(Node node) {
        super(node);
    }

    @Override
    public void migrationStarted(MigrationState state) {}

    @Override
    public void migrationFinished(MigrationState state) {}

    @Override
    public void replicaMigrationCompleted(ReplicaMigrationEvent event) {
        success.record(event.getElapsedTime());
    }

    @Override
    public void replicaMigrationFailed(ReplicaMigrationEvent event) {
        failure.record(event.getElapsedTime());
    }

    @Override
    public List<MetricFamilySamples> collect() {
        List<String> labels = clusterLabelNames("outcome");
        CounterMetricFamily outcomes =
                new CounterMetricFamily(
                        "seatunnel_engine_replica_migrations",
                        "Replica migration outcomes observed by this member",
                        labels);
        CounterMetricFamily durationSamples =
                new CounterMetricFamily(
                        "seatunnel_engine_replica_migration_duration_samples",
                        "Replica migration outcomes with positive reported duration",
                        labels);
        CounterMetricFamily durationSeconds =
                new CounterMetricFamily(
                        "seatunnel_engine_replica_migration_duration_seconds",
                        "Cumulative positive replica migration duration in seconds",
                        labels);
        addOutcome("success", success, outcomes, durationSamples, durationSeconds);
        addOutcome("failure", failure, outcomes, durationSamples, durationSeconds);
        return Arrays.asList(outcomes, durationSamples, durationSeconds);
    }

    private void addOutcome(
            String outcome,
            OutcomeCounters counters,
            CounterMetricFamily outcomes,
            CounterMetricFamily durationSamples,
            CounterMetricFamily durationSeconds) {
        List<String> labels = labelValues(outcome);
        durationSamples.addMetric(labels, counters.durationSamples.get());
        durationSeconds.addMetric(labels, counters.durationMillis.get() / 1000.0);
        outcomes.addMetric(labels, counters.outcomes.get());
    }

    private static final class OutcomeCounters {
        private final AtomicLong outcomes = new AtomicLong();
        private final AtomicLong durationSamples = new AtomicLong();
        private final AtomicLong durationMillis = new AtomicLong();

        private void record(long elapsedMillis) {
            outcomes.incrementAndGet();
            // Hazelcast also uses zero for assignments without a measured duration.
            if (elapsedMillis > 0) {
                durationMillis.addAndGet(elapsedMillis);
                durationSamples.incrementAndGet();
            }
        }
    }
}
