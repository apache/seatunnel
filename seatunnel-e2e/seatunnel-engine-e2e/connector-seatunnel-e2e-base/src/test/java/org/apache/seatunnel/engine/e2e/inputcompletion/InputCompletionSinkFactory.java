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

package org.apache.seatunnel.engine.e2e.inputcompletion;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import com.google.auto.service.AutoService;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

/** Test-only lifecycle ledger shared by the in-process engine nodes. */
@AutoService(Factory.class)
public class InputCompletionSinkFactory implements TableSinkFactory {
    public static final AtomicInteger WRITES = new AtomicInteger();
    public static final AtomicInteger FINISHES = new AtomicInteger();
    public static final AtomicInteger PREPARES = new AtomicInteger();
    public static final AtomicInteger FINAL_PREPARES = new AtomicInteger();
    public static final AtomicInteger CLOSES = new AtomicInteger();
    private static final Option<Boolean> FAIL_FINISH =
            Options.key("fail_finish")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Reject input completion in the test writer.");

    public static void reset() {
        WRITES.set(0);
        FINISHES.set(0);
        PREPARES.set(0);
        FINAL_PREPARES.set(0);
        CLOSES.set(0);
    }

    @Override
    public String factoryIdentifier() {
        return "InputCompletionTest";
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder().optional(FAIL_FINISH).build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        boolean failFinish = context.getOptions().get(FAIL_FINISH);
        return () -> new CompletionSink(failFinish);
    }

    private static class CompletionSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {
        private final boolean failFinish;

        private CompletionSink(boolean failFinish) {
            this.failFinish = failFinish;
        }

        @Override
        public String getPluginName() {
            return "InputCompletionTest";
        }

        @Override
        public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
            return new CompletionWriter(failFinish);
        }
    }

    private static class CompletionWriter implements SinkWriter<SeaTunnelRow, Void, Void> {
        private final boolean failFinish;
        private boolean finished;

        private CompletionWriter(boolean failFinish) {
            this.failFinish = failFinish;
        }

        @Override
        public void write(SeaTunnelRow row) {
            WRITES.incrementAndGet();
        }

        @Override
        public void finish() throws IOException {
            FINISHES.incrementAndGet();
            if (failFinish) {
                throw new IOException("Intentional incomplete input");
            }
            finished = true;
        }

        @Override
        public Optional<Void> prepareCommit() {
            PREPARES.incrementAndGet();
            if (finished) {
                FINAL_PREPARES.incrementAndGet();
            }
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {
            CLOSES.incrementAndGet();
        }
    }
}
