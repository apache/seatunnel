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

package org.apache.seatunnel.engine.e2e.partialsavepointstop;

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
 * Factory of the test-only sink used by the partial-savepoint force-stop E2E.
 *
 * <p>Registered through {@code @AutoService} like the other test-tree fixtures of this module, so
 * the in-JVM Zeta cluster discovers it from the test classpath.
 */
@AutoService(Factory.class)
public class PartialSavepointStopSinkFactory implements TableSinkFactory {

    /** Plugin name referenced by the test conf's {@code sink} blocks. */
    public static final String IDENTIFIER = "PartialSavepointStopTest";

    /** Rendezvous key shared with the test. */
    public static final Option<String> GATE_KEY =
            Options.key("gate_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Rendezvous key shared with the test");

    /** Identifies one pipeline of the job inside {@link PartialSavepointStopGate}. */
    public static final Option<String> RECORD_KEY =
            Options.key("record_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Pipeline key used to record snapshots for this sink");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder().required(GATE_KEY, RECORD_KEY).build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () -> new PartialSavepointStopSink(options.get(GATE_KEY), options.get(RECORD_KEY));
    }
}
