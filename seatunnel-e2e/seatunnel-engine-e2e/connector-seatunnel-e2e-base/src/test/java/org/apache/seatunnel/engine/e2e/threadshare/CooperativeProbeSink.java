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

package org.apache.seatunnel.engine.e2e.threadshare;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Test-only sink that reports which worker thread ran each part of its task.
 *
 * <p>{@link #getWriterStateSerializer()} is called exactly once per sink task, from {@code
 * SinkFlowLifeCycle#init()}, so the thread it runs on is the thread the engine chose for the task's
 * {@code init()}: the task's own dedicated thread when tasks do not share threads, or the
 * deployment thread when the task group is handed to the cooperative thread-share queue. The writer
 * records the thread of every {@code write()} call, so a test can tell the two execution models
 * apart: a dedicated thread runs {@code init()} and {@code call()} both, while a cooperative task
 * never writes a row on the thread that initialized it.
 */
public class CooperativeProbeSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    /** Ids of the threads that ran {@code init()} of a sink task of this sink. */
    public static final Set<Long> INIT_THREADS = ConcurrentHashMap.newKeySet();

    @Override
    public CooperativeProbeSinkWriter createWriter(SinkWriter.Context context) {
        return new CooperativeProbeSinkWriter();
    }

    /** Called once per sink task from {@code SinkFlowLifeCycle#init()}: records the thread. */
    @Override
    public Optional<Serializer<Void>> getWriterStateSerializer() {
        INIT_THREADS.add(Thread.currentThread().getId());
        return Optional.empty();
    }

    @Override
    public String getPluginName() {
        return CooperativeProbeSinkFactory.IDENTIFIER;
    }

    public static void reset() {
        INIT_THREADS.clear();
    }
}
