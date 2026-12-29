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

package org.apache.seatunnel.engine.e2e.jobisolation;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;

import com.google.auto.service.AutoService;

/**
 * Registers {@link CheckpointIsolationProbeSink} for {@code JobCheckpointIsolationIT}.
 *
 * <p>The sink is a test fixture: it has no output, it only records the engine's checkpoint
 * lifecycle into {@link #PROBE_FILE} and can be armed to fail one checkpoint snapshot through
 * {@link #FAIL_MARKER}.
 */
@AutoService(Factory.class)
public class CheckpointIsolationProbeSinkFactory implements TableSinkFactory {

    /** Plugin name referenced by the test confs' {@code sink} blocks. */
    public static final String IDENTIFIER = "CheckpointIsolationProbe";

    /** File the sink appends its lifecycle events to. */
    public static final Option<String> PROBE_FILE =
            Options.key("probe_file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Probe file the sink writer appends checkpoint lifecycle events to");

    /** Marker file that arms a single checkpoint snapshot failure when it exists. */
    public static final Option<String> FAIL_MARKER =
            Options.key("fail_marker")
                    .stringType()
                    .defaultValue("")
                    .withDescription(
                            "Marker file that, when present, makes the next checkpoint snapshot fail once");

    /**
     * How long a restored writer stays inside {@code restoreWriter}. Used to hold one pipeline in
     * its restore while another job is observed.
     */
    public static final Option<Long> RESTORE_GATE_MS =
            Options.key("restore_gate_ms")
                    .longType()
                    .defaultValue(0L)
                    .withDescription("Milliseconds a restored writer parks inside restoreWriter");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(PROBE_FILE)
                .optional(FAIL_MARKER, RESTORE_GATE_MS)
                .build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        String probeFile = context.getOptions().get(PROBE_FILE);
        String failMarker = context.getOptions().get(FAIL_MARKER);
        long restoreGateMillis = context.getOptions().get(RESTORE_GATE_MS);
        return () -> new CheckpointIsolationProbeSink(probeFile, failMarker, restoreGateMillis);
    }
}
