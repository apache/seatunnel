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

package org.apache.seatunnel.engine.e2e.commitfailure;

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
 * Factory of the test-only commit-failure sink used by {@code CheckpointCommitFailureRestoreIT}.
 *
 * <p>Registered through {@code @AutoService} like the other test-tree sinks of this module, so the
 * in-JVM Zeta cluster discovers it from the test classpath.
 */
@AutoService(Factory.class)
public class CommitFailureSinkFactory implements TableSinkFactory {

    /** Plugin name referenced by the test conf's {@code sink} block. */
    public static final String IDENTIFIER = "CommitFailureProbeTest";

    /** Key that binds the sink to the recorder armed by the test. */
    public static final Option<String> PROBE_KEY =
            Options.key("probe_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Probe key shared with the test that arms the commit failure");

    /** Makes the sink commit in the writer's own task instead of an aggregated committer task. */
    public static final Option<Boolean> COMMIT_IN_WRITER_TASK =
            Options.key("commit_in_writer_task")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Commit through a SinkCommitter in the writer's task instead of an"
                                    + " aggregated committer");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder().required(PROBE_KEY).optional(COMMIT_IN_WRITER_TASK).build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () ->
                new CommitFailureSink(options.get(PROBE_KEY), options.get(COMMIT_IN_WRITER_TASK));
    }
}
