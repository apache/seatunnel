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

package org.apache.seatunnel.connectors.seatunnel.iceberg.source.reader;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.split.IcebergFileScanTaskSplit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

class IcebergSourceReaderTest {

    /** The split and the no-more-splits signal arrive right after the reader saw an empty queue. */
    @Test
    void splitArrivingAfterAnEmptyPollIsNotLost() throws Exception {
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        Mockito.when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        IcebergSourceReader reader =
                new IcebergSourceReader(
                        context,
                        Mockito.mock(IcebergSourceConfig.class),
                        Collections.emptyMap(),
                        Collections.emptyMap());
        IcebergFileScanTaskSplit split = Mockito.mock(IcebergFileScanTaskSplit.class);
        BlockingQueue<IcebergFileScanTaskSplit> queue =
                new LinkedBlockingQueue<IcebergFileScanTaskSplit>() {
                    @Override
                    public IcebergFileScanTaskSplit poll() {
                        IcebergFileScanTaskSplit next = super.poll();
                        if (next == null) {
                            reader.addSplits(Collections.singletonList(split));
                            reader.handleNoMoreSplits();
                        }
                        return next;
                    }
                };
        ReflectionUtils.setField(reader, "pendingSplits", queue);

        Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
        Mockito.when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        Mockito.verify(context, Mockito.never()).signalNoMoreElement();
        Assertions.assertEquals(Collections.singletonList(split), reader.snapshotState(1L));
    }
}
