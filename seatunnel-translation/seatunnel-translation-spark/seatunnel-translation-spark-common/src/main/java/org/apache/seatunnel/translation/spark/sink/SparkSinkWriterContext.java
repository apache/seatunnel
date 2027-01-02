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

package org.apache.seatunnel.translation.spark.sink;

import org.apache.seatunnel.api.event.DefaultEventProcessor;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;

/** Keeps Spark's historical task index separate from the retry-stable partition index. */
public class SparkSinkWriterContext extends DefaultSinkWriterContext {
    private final int partitionId;

    public SparkSinkWriterContext(
            String jobId,
            int partitionId,
            long taskId,
            int parallelism,
            DirtyRecordCollector dirtyRecordCollector) {
        super((int) taskId, parallelism, new DefaultEventProcessor(jobId), dirtyRecordCollector);
        this.partitionId = partitionId;
    }

    @Override
    public int getStableSubtaskIndex() {
        return partitionId;
    }
}
