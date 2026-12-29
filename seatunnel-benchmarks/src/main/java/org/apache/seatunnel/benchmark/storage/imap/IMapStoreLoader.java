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

package org.apache.seatunnel.benchmark.storage.imap;

import com.hazelcast.internal.partition.IPartitionService;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.impl.MapService;
import com.hazelcast.map.impl.MapServiceContext;
import com.hazelcast.map.impl.operation.IsKeyLoadFinishedOperation;
import com.hazelcast.map.impl.operation.IsPartitionLoadedOperationFactory;
import com.hazelcast.map.impl.operation.MapOperationProvider;
import com.hazelcast.partition.PartitioningStrategy;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.OperationFactory;
import com.hazelcast.spi.impl.operationservice.OperationService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Reloads IMap entries from the MapStore and returns once a completion check sees the load done.
 *
 * <p>{@code IMap.loadAll} starts the load and then waits in Hazelcast's {@code
 * MapProxySupport.waitUntilLoaded}, which sleeps one second between completion checks. A timed
 * {@code loadAll} therefore reports whole seconds instead of the load cost. This loader submits the
 * same load operations and asks the same completion questions, but checks again after a small
 * fraction of the time already waited.
 *
 * <p>A timed call measures the load as this poller observes it. It includes the completion checks
 * themselves and ends at the first check after the load finished, so it runs past the real
 * completion by up to one check interval plus the thread wake-up delay. Differences of that size
 * are measurement noise, which matters most for loads of a few milliseconds or less.
 */
public final class IMapStoreLoader {

    private static final long MIN_POLL_INTERVAL_NANOS = TimeUnit.MICROSECONDS.toNanos(50);
    private static final long MAX_POLL_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    /** The next check waits 1/32 of the time already waited, within the bounds above. */
    private static final int POLL_INTERVAL_SHIFT = 5;

    private final String mapName;
    private final OperationService operationService;
    private final IPartitionService partitionService;
    private final MapServiceContext mapServiceContext;

    public IMapStoreLoader(NodeEngine nodeEngine, String mapName) {
        this.mapName = mapName;
        this.operationService = nodeEngine.getOperationService();
        this.partitionService = nodeEngine.getPartitionService();
        MapService mapService = nodeEngine.getService(MapService.SERVICE_NAME);
        this.mapServiceContext = mapService.getMapServiceContext();
    }

    /**
     * Reloads every persisted entry and replaces the values held in memory, like {@code
     * IMap.loadAll(true)}.
     */
    public void loadAll() {
        try {
            long startNanos = System.nanoTime();
            int mapNamePartition = partitionService.getPartitionId(mapName);
            Operation loadMap =
                    mapServiceContext
                            .getMapOperationProvider(mapName)
                            .createLoadMapOperation(mapName, true);
            operationService
                    .invokeOnPartition(MapService.SERVICE_NAME, loadMap, mapNamePartition)
                    .get();

            // Partitions report themselves loaded until the key load has handed them their keys.
            while (!isKeyLoadFinished(mapNamePartition)) {
                pause(startNanos);
            }
            int partitionCount = partitionService.getPartitionCount();
            List<Integer> partitions = new ArrayList<>(partitionCount);
            for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
                partitions.add(partitionId);
            }
            awaitLoaded(partitions, startNanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while loading IMap " + mapName, e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to load IMap " + mapName + " from its MapStore", e);
        }
    }

    /**
     * Reloads the given keys and replaces the values held in memory, like {@code IMap.loadAll(keys,
     * true)}.
     *
     * @param keys keys to read from the MapStore
     */
    public void loadKeys(Collection<?> keys) {
        try {
            long startNanos = System.nanoTime();
            PartitioningStrategy<?> partitioningStrategy =
                    mapServiceContext.getMapContainer(mapName).getPartitioningStrategy();
            Map<Integer, List<Data>> keysByPartition = new HashMap<>();
            for (Object key : keys) {
                Data dataKey = mapServiceContext.toData(key, partitioningStrategy);
                keysByPartition
                        .computeIfAbsent(
                                partitionService.getPartitionId(dataKey),
                                partitionId -> new ArrayList<>())
                        .add(dataKey);
            }

            MapOperationProvider operationProvider =
                    mapServiceContext.getMapOperationProvider(mapName);
            List<Future<?>> submitted = new ArrayList<>(keysByPartition.size());
            for (Map.Entry<Integer, List<Data>> partitionKeys : keysByPartition.entrySet()) {
                Operation loadKeys =
                        operationProvider.createLoadAllOperation(
                                mapName, partitionKeys.getValue(), true);
                submitted.add(
                        operationService.invokeOnPartition(
                                MapService.SERVICE_NAME, loadKeys, partitionKeys.getKey()));
            }
            // Each partition registers its value load before it answers, so later checks see it.
            for (Future<?> registered : submitted) {
                registered.get();
            }
            awaitLoaded(keysByPartition.keySet(), startNanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while loading IMap " + mapName, e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to load keys of IMap " + mapName + " from its MapStore", e);
        }
    }

    private boolean isKeyLoadFinished(int mapNamePartition) throws Exception {
        Future<Boolean> finished =
                operationService.invokeOnPartition(
                        MapService.SERVICE_NAME,
                        new IsKeyLoadFinishedOperation(mapName),
                        mapNamePartition);
        return Boolean.TRUE.equals(finished.get());
    }

    private void awaitLoaded(Collection<Integer> partitions, long startNanos) throws Exception {
        OperationFactory isPartitionLoaded = new IsPartitionLoadedOperationFactory(mapName);
        Collection<Integer> pending = partitions;
        while (true) {
            Map<Integer, Object> loaded =
                    operationService.invokeOnPartitions(
                            MapService.SERVICE_NAME, isPartitionLoaded, pending);
            List<Integer> unfinished = new ArrayList<>();
            for (Map.Entry<Integer, Object> partition : loaded.entrySet()) {
                if (!Boolean.TRUE.equals(partition.getValue())) {
                    unfinished.add(partition.getKey());
                }
            }
            if (unfinished.isEmpty()) {
                return;
            }
            pending = unfinished;
            pause(startNanos);
        }
    }

    private static void pause(long startNanos) throws InterruptedException {
        long waitedNanos = System.nanoTime() - startNanos;
        LockSupport.parkNanos(
                Math.max(
                        MIN_POLL_INTERVAL_NANOS,
                        Math.min(MAX_POLL_INTERVAL_NANOS, waitedNanos >> POLL_INTERVAL_SHIFT)));
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }
}
