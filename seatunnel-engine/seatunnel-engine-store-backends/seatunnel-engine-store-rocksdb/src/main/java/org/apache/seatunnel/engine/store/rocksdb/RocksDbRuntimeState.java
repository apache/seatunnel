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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CheckpointStateKeys;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobRegistration;
import org.apache.seatunnel.engine.store.JobRegistrationSnapshot;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/** Tables used while scheduling, recovering, and cleaning up a job. Family numbers are on disk. */
final class RocksDbRuntimeState {
    private RocksDbRuntimeState() {}

    static final class Jobs extends RocksDbRows<Object, Object> implements JobStateStore {
        Jobs(RocksDbControlDatabase database) {
            super(database, RocksDbFamily.JOB_STATE, Object.class, Object.class);
        }
    }

    static final class Times extends RocksDbRows<Object, Long[]>
            implements StateTimestampStateStore {
        Times(RocksDbControlDatabase database) {
            super(database, RocksDbFamily.TIMESTAMPS, Object.class, Long[].class);
        }
    }

    static final class Registrations extends RocksDbRows<Long, JobRegistration>
            implements JobInfoStateStore<JobRegistration> {
        Registrations(RocksDbControlDatabase database) {
            super(database, RocksDbFamily.REGISTRATIONS, Long.class, JobRegistrationSnapshot.class);
        }

        @Override
        public List<Map.Entry<Long, JobRegistration>> jobsForRecovery(Set<Long> ownedJobs) {
            List<Map.Entry<Long, JobRegistration>> pending = new ArrayList<>();
            database.scanKeys(
                    new byte[] {family},
                    key -> {
                        Long job = readKey(key);
                        if (!ownedJobs.contains(job)) {
                            pending.add(Map.entry(job, readValue(database.get(key))));
                        }
                        return true;
                    });
            return pending;
        }

        @Override
        byte[] value(JobRegistration value) {
            return super.value(
                    new JobRegistrationSnapshot(
                            value.getInitializationTimestamp(), value.deploymentBytes()));
        }
    }

    static final class Slots
            extends RocksDbRows<PipelineLocation, Map<TaskGroupLocation, SlotAllocation>>
            implements SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation> {
        @SuppressWarnings({"rawtypes", "unchecked"})
        Slots(RocksDbControlDatabase database) {
            super(database, RocksDbFamily.SLOT_PROFILES, PipelineLocation.class, (Class) Map.class);
        }

        @Override
        byte[] value(Map<TaskGroupLocation, SlotAllocation> values) {
            return super.value(new HashMap<>(values));
        }
    }

    static final class Cleanup<K, V> extends RocksDbRows<K, V> implements CleanupStateStore<K, V> {
        private final ReentrantLock[] locks = new ReentrantLock[64];

        Cleanup(
                RocksDbControlDatabase database,
                RocksDbFamily family,
                Class<K> key,
                Class<V> value) {
            super(database, family, key, value);
            Arrays.setAll(locks, ignored -> new ReentrantLock());
        }

        private ReentrantLock lockFor(K key) {
            return locks[Math.floorMod(key.hashCode(), locks.length)];
        }

        @Override
        public void put(K key, V value) {
            lock(key);
            try {
                super.put(key, value);
            } finally {
                unlock(key);
            }
        }

        @Override
        public V putIfAbsent(K key, V value) {
            lock(key);
            try {
                return super.putIfAbsent(key, value);
            } finally {
                unlock(key);
            }
        }

        @Override
        public void remove(K key) {
            lock(key);
            try {
                super.remove(key);
            } finally {
                unlock(key);
            }
        }

        @Override
        public boolean remove(K key, V expected) {
            lock(key);
            try {
                return super.remove(key, expected);
            } finally {
                unlock(key);
            }
        }

        @Override
        public boolean replace(K key, V expected, V next) {
            lock(key);
            try {
                return super.replace(key, expected, next);
            } finally {
                unlock(key);
            }
        }

        @Override
        public void lock(K key) {
            lockFor(key).lock();
        }

        @Override
        public void unlock(K key) {
            lockFor(key).unlock();
        }
    }

    static final class Counters implements CounterStateStore<String> {
        private final RocksDbRows<String, Long> rows;

        Counters(RocksDbControlDatabase db, RocksDbFamily family) {
            rows = new RocksDbRows<>(db, family, String.class, Long.class);
        }

        @Override
        public boolean initializeIfAbsent(String key, long initialValue) {
            return rows.putIfAbsent(key, initialValue) == null;
        }

        @Override
        public Long get(String key) {
            return rows.get(key);
        }

        @Override
        public Long incrementAndGet(String key) {
            return addAndGet(key, 1);
        }

        @Override
        public Long addAndGet(String key, long delta) {
            return rows.compute(
                    key, (ignored, current) -> current == null ? null : current + delta);
        }

        @Override
        public void set(String key, long value) {
            rows.put(key, value);
        }

        @Override
        public void remove(String key) {
            rows.remove(key);
        }
    }

    static final class References implements ConnectorJarRefCountStore<ConnectorJarIdentifier> {
        private final RocksDbRows<ConnectorJarIdentifier, Long> rows;

        References(RocksDbControlDatabase database) {
            rows =
                    new RocksDbRows<>(
                            database,
                            RocksDbFamily.CONNECTOR_REFERENCES,
                            ConnectorJarIdentifier.class,
                            Long.class);
        }

        @Override
        public void retain(ConnectorJarIdentifier key, Runnable installIfMissing) {
            rows.compute(
                    key,
                    (ignored, count) -> {
                        if (count == null) {
                            installIfMissing.run();
                            return 1L;
                        }
                        return count + 1;
                    });
        }

        @Override
        public boolean retainIfPresent(ConnectorJarIdentifier key) {
            return rows.compute(key, (ignored, count) -> count == null ? null : count + 1) != null;
        }

        @Override
        public void release(ConnectorJarIdentifier key) {
            rows.compute(key, (ignored, count) -> count == null ? null : Math.max(0, count - 1));
        }

        @Override
        public boolean contains(ConnectorJarIdentifier key) {
            return rows.containsKey(key);
        }

        @Override
        public Collection<ConnectorJarIdentifier> unusedKeys() {
            return rows.entrySet().stream()
                    .filter(entry -> entry.getValue() == 0)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());
        }

        @Override
        public void deleteIfUnused(ConnectorJarIdentifier key, Runnable delete) {
            synchronized (rows.database) {
                if (Long.valueOf(0).equals(rows.get(key))) {
                    delete.run();
                    rows.remove(key);
                }
            }
        }

        @Override
        public int size() {
            return rows.size();
        }

        @Override
        public long totalReferences() {
            return rows.values().stream().mapToLong(Long::longValue).sum();
        }
    }

    static final class Checkpoints
            implements CheckpointControlStore<TaskLocation, TaskGroupLocation> {
        private final Jobs jobs;
        private final String status;
        private final String ready;

        Checkpoints(Jobs jobs, long job, int pipeline) {
            this.jobs = jobs;
            status = CheckpointStateKeys.status(job, pipeline);
            ready = CheckpointStateKeys.readyToClose(job, pipeline);
        }

        @Override
        public CheckpointCoordinatorStatus getStatus() {
            return (CheckpointCoordinatorStatus) jobs.get(status);
        }

        @Override
        public CheckpointCoordinatorStatus replaceStatus(CheckpointCoordinatorStatus next) {
            synchronized (jobs.database) {
                CheckpointCoordinatorStatus current = getStatus();
                if (current != null) {
                    jobs.put(status, next);
                }
                return current;
            }
        }

        @Override
        @SuppressWarnings("unchecked")
        public Set<TaskLocation> getReadyToCloseTasks() {
            return (Set<TaskLocation>) jobs.getOrDefault(ready, Collections.emptySet());
        }

        @Override
        public void addReadyToCloseTasks(Set<TaskLocation> tasks) {
            synchronized (jobs.database) {
                Set<TaskLocation> merged = new HashSet<>(getReadyToCloseTasks());
                merged.addAll(tasks);
                jobs.put(ready, merged);
            }
        }

        @Override
        public void clearReadyToCloseTasks() {
            jobs.remove(ready);
        }

        @Override
        public boolean isTaskGroupFinished(TaskGroupLocation group) {
            return ExecutionState.FINISHED.equals(jobs.get(group));
        }
    }
}
