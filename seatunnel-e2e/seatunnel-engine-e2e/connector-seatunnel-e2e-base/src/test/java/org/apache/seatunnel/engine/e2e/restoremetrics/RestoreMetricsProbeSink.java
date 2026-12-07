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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSimpleSink;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

import java.io.IOException;

/**
 * Test-only sink that writes nowhere and only counts what the engine did with it.
 *
 * <p>See {@link RestoreMetricsProbeSinkFactory} for why this fixture exists.
 */
public class RestoreMetricsProbeSink extends AbstractSimpleSink<SeaTunnelRow, Void> {

    private final ReadonlyConfig config;

    public RestoreMetricsProbeSink(ReadonlyConfig config) {
        this.config = config;
    }

    @Override
    public AbstractSinkWriter<SeaTunnelRow, Void> createWriter(SinkWriter.Context context)
            throws IOException {
        return new RestoreMetricsProbeSinkWriter(config);
    }

    @Override
    public String getPluginName() {
        return RestoreMetricsProbeSinkFactory.IDENTIFIER;
    }
}
