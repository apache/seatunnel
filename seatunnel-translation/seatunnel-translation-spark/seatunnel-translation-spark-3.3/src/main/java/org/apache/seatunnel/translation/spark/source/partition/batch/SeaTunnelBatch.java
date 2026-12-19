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

package org.apache.seatunnel.translation.spark.source.partition.batch;

import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SupportCoordinate;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;
import org.apache.seatunnel.translation.spark.source.SparkDriverSplitEnumerator;

import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A physical plan of SeaTunnel source */
public class SeaTunnelBatch implements Batch {

    private final SeaTunnelSource<SeaTunnelRow, ?, ?> source;

    private final int parallelism;
    private final String jobId;
    private final Map<String, String> envOptions;

    private final MultiTableManager multiTableManager;

    private InputPartition[] plannedPartitions;

    public SeaTunnelBatch(
            SeaTunnelSource<SeaTunnelRow, ?, ?> source,
            int parallelism,
            String jobId,
            Map<String, String> envOptions,
            MultiTableManager multiTableManager) {
        this.source = source;
        this.parallelism = parallelism;
        this.jobId = jobId;
        this.envOptions = envOptions;
        this.multiTableManager = multiTableManager;
    }

    @Override
    public synchronized InputPartition[] planInputPartitions() {
        if (plannedPartitions != null) {
            return plannedPartitions;
        }
        if (source instanceof SupportCoordinate) {
            plannedPartitions =
                    new SeaTunnelBatchInputPartition[] {new SeaTunnelBatchInputPartition(0)};
            return plannedPartitions;
        }
        if (SparkDriverSplitEnumerator.supportsDriverSideEnumeration(source)) {
            Optional<List<SparkDriverSplitEnumerator.AssignedSplitPartition>> assignedPartitions =
                    SparkDriverSplitEnumerator.enumerate(source, parallelism, jobId);
            if (assignedPartitions.isPresent()) {
                List<SparkDriverSplitEnumerator.AssignedSplitPartition> assignedList =
                        assignedPartitions.get();
                InputPartition[] partitions = new SeaTunnelBatchInputPartition[assignedList.size()];
                for (int i = 0; i < assignedList.size(); i++) {
                    SparkDriverSplitEnumerator.AssignedSplitPartition assigned =
                            assignedList.get(i);
                    partitions[i] =
                            new SeaTunnelBatchInputPartition(
                                    assigned.getSubtaskId(), assigned.getSerializedSplits());
                }
                plannedPartitions = partitions;
                return plannedPartitions;
            }
        }
        InputPartition[] partitions = new SeaTunnelBatchInputPartition[parallelism];
        for (int partitionId = 0; partitionId < parallelism; partitionId++) {
            partitions[partitionId] = new SeaTunnelBatchInputPartition(partitionId);
        }
        plannedPartitions = partitions;
        return plannedPartitions;
    }

    @Override
    public PartitionReaderFactory createReaderFactory() {
        return new SeaTunnelBatchPartitionReaderFactory(
                source, parallelism, jobId, envOptions, multiTableManager);
    }
}
