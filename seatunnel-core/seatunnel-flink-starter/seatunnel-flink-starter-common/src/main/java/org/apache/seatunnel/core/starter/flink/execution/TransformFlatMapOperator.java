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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;

import org.apache.flink.streaming.api.operators.AbstractUdfStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.ChainingStrategy;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.TimestampedCollector;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/**
 * Runs a flat-map transform and releases the rows it holds back at the points {@link
 * SeaTunnelFlatMapTransform#flush()} names: before the checkpoint barrier leaves this operator and
 * at the end of a bounded input. A plain {@code FlatMapFunction} has neither hook, which is why the
 * transform runs as an operator.
 */
class TransformFlatMapOperator
        extends AbstractUdfStreamOperator<SeaTunnelRow, TransformExecuteProcessor.ArrayFlatMap>
        implements OneInputStreamOperator<SeaTunnelRow, SeaTunnelRow>, BoundedOneInput {

    private static final long serialVersionUID = 1L;

    private transient TimestampedCollector<SeaTunnelRow> collector;

    TransformFlatMapOperator(TransformExecuteProcessor.ArrayFlatMap function) {
        super(function);
        chainingStrategy = ChainingStrategy.ALWAYS;
    }

    @Override
    public void open() throws Exception {
        super.open();
        collector = new TimestampedCollector<>(output);
    }

    @Override
    public void processElement(StreamRecord<SeaTunnelRow> element) throws Exception {
        collector.setTimestamp(element);
        userFunction.flatMap(element.getValue(), collector);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        flushHeldRows();
    }

    @Override
    public void endInput() throws Exception {
        flushHeldRows();
    }

    private void flushHeldRows() {
        collector.eraseTimestamp();
        userFunction.flush(collector);
    }
}
