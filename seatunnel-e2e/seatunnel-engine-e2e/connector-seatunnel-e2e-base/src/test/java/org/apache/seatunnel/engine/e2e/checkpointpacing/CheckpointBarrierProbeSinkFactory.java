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

package org.apache.seatunnel.engine.e2e.checkpointpacing;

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
 * Factory of the test-only sink that records, for every checkpoint, when its barrier reached the
 * task.
 *
 * <p>The factory is registered through {@code @AutoService} like the other test-tree sinks of this
 * module, so the in-JVM Zeta cluster discovers it from the test classpath.
 *
 * <p>{@link #SNAPSHOT_HOLD_MILLIS} lets the pacing test separate a checkpoint's completion from its
 * trigger: the completed timestamp is stamped only after the task acknowledges the barrier, and the
 * acknowledgement waits for {@code snapshotState} to return.
 */
@AutoService(Factory.class)
public class CheckpointBarrierProbeSinkFactory implements TableSinkFactory {

    /** Plugin name referenced by the test conf's {@code sink} block. */
    public static final String IDENTIFIER = "CheckpointBarrierProbeTest";

    /** Key that binds the sink to the observations the test reads. */
    public static final Option<String> PROBE_KEY =
            Options.key("probe_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Probe key shared with the test; identifies the recorded barrier arrivals");

    /** Directory that receives one text file per writer instance with the rows it consumed. */
    public static final Option<String> OUTPUT_PATH =
            Options.key("output_path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Directory that receives one line per written row");

    /**
     * Delay applied to every {@code snapshotState} before the task acknowledges the barrier.
     *
     * <p>The coordinator stamps a checkpoint's completed timestamp on its final acknowledgement, so
     * this option makes the completion observably later than the trigger by a known delay.
     */
    public static final Option<Long> SNAPSHOT_HOLD_MILLIS =
            Options.key("snapshot_hold_millis")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "Milliseconds to hold each snapshotState before acknowledging the barrier");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(PROBE_KEY, OUTPUT_PATH)
                .optional(SNAPSHOT_HOLD_MILLIS)
                .build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () ->
                new CheckpointBarrierProbeSink(
                        options.get(PROBE_KEY),
                        options.get(OUTPUT_PATH),
                        options.get(SNAPSHOT_HOLD_MILLIS));
    }
}
