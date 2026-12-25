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

package org.apache.seatunnel.translation.flink.schema;

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

/**
 * Forwards every row unchanged. It stands where SeaTunnel 3.1.0 put its schema handler before a
 * sink that supports schema evolution, in streaming jobs that do not enable schema evolution.
 *
 * <p>Flink derives the id of an operator without a uid from its place in the graph. Without an
 * operator here, the source, writer and committer get other ids than in 3.1.0, and a 3.1.0
 * savepoint cannot be restored. The state of the 3.1.0 handler is restored into this operator and
 * kept as it is, which needs {@link BroadcastSchemaSinkOperator.TableEpochEntry}.
 */
public class LegacySchemaHandlerOperator extends AbstractStreamOperator<SeaTunnelRow>
        implements OneInputStreamOperator<SeaTunnelRow, SeaTunnelRow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void processElement(StreamRecord<SeaTunnelRow> element) {
        output.collect(element);
    }
}
