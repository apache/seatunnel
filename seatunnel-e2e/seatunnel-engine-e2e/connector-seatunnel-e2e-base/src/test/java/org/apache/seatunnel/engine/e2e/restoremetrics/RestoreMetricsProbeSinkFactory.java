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

package org.apache.seatunnel.engine.e2e.restoremetrics;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;

import com.google.auto.service.AutoService;

/**
 * Test-only sink used to force exactly one task failure and to pace the rows the pipeline writes.
 *
 * <p>It is a fixture, not a connector: it writes nothing anywhere and exists only so an engine E2E
 * can observe the runtime metrics of a pipeline that fails once and is then restored.
 */
@AutoService(Factory.class)
public class RestoreMetricsProbeSinkFactory implements TableSinkFactory {

    public static final String IDENTIFIER = "RestoreMetricsProbe";

    public static final Option<String> SINK_LABEL =
            Options.key("sink.label")
                    .stringType()
                    .defaultValue("probe")
                    .withDescription("Label that groups the writers of this sink instance.");

    public static final Option<Integer> FAIL_AFTER_ROWS =
            Options.key("fail.after.rows")
                    .intType()
                    .defaultValue(-1)
                    .withDescription(
                            "Fail this sink on purpose after this many rows written by the first "
                                    + "writer; a negative value never fails.");

    public static final Option<Integer> WRITE_INTERVAL_MS =
            Options.key("write.interval.ms")
                    .intType()
                    .defaultValue(0)
                    .withDescription(
                            "Sleep between two written rows, so the written-row metric grows at a "
                                    + "pace the test can observe.");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .optional(SINK_LABEL, FAIL_AFTER_ROWS, WRITE_INTERVAL_MS)
                .build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        return () -> new RestoreMetricsProbeSink(context.getOptions());
    }
}
