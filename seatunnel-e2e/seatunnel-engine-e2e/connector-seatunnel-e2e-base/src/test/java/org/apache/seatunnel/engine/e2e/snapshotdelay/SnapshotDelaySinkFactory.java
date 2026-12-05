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

package org.apache.seatunnel.engine.e2e.snapshotdelay;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;

import com.google.auto.service.AutoService;

/**
 * Factory of the test-only sink that delays its writer inside {@code snapshotState}, so a pipeline
 * can be made to complete checkpoints more slowly than its sibling pipeline of the same job.
 *
 * <p>The factory is registered through {@code @AutoService} like the other test-tree sinks of this
 * module, so the in-JVM Zeta cluster discovers it from the test classpath.
 */
@AutoService(Factory.class)
public class SnapshotDelaySinkFactory implements TableSinkFactory {

    /** Plugin name referenced by the test conf's {@code sink} block. */
    public static final String IDENTIFIER = "SnapshotDelayTest";

    /**
     * Time the writer spends inside {@code snapshotState} before it acknowledges the checkpoint
     * barrier. Because the coordinator schedules a single checkpoint at a time, a delay longer than
     * {@code checkpoint.interval} makes this pipeline fall behind its sibling and produce lower
     * checkpoint ids.
     */
    public static final Option<Long> SNAPSHOT_HOLD_MS =
            Options.key("snapshot_hold_ms")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "Milliseconds the writer blocks inside snapshotState before acknowledging the barrier");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    /**
     * Key under which the writer records the checkpoint ids it received in {@link
     * SnapshotDelayProbe}; it identifies the pipeline inside the test.
     */
    public static final Option<String> RECORD_KEY =
            Options.key("record_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Key used to expose the checkpoint ids received by this pipeline in SnapshotDelayProbe");

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder().required(SNAPSHOT_HOLD_MS, RECORD_KEY).build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () -> new SnapshotDelaySink(options.get(SNAPSHOT_HOLD_MS), options.get(RECORD_KEY));
    }
}
