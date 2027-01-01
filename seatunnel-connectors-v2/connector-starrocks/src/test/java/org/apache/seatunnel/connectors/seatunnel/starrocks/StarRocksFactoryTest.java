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

package org.apache.seatunnel.connectors.seatunnel.starrocks;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.StarRocksSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.starrocks.source.StarRocksSourceFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class StarRocksFactoryTest {

    @Test
    void optionRule() {
        Assertions.assertTrue(
                new StarRocksSinkFactory()
                        .optionRule()
                        .getOptionalOptions()
                        .contains(StarRocksSinkOptions.SINK_ENABLE_2PC));
        StarRocksSourceFactory sourceFactory = new StarRocksSourceFactory();
        Assertions.assertNotNull(sourceFactory.optionRule());
        Assertions.assertTrue(
                sourceFactory
                        .optionRule()
                        .getOptionalOptions()
                        .contains(StarRocksSourceOptions.BE_HOST_PORT_MAPPING));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registersCommitterAndSerializersOnlyWhen2pcIsEnabled(boolean enabled) throws IOException {
        Map<String, Object> options = new HashMap<>();
        options.put("nodeUrls", List.of("localhost:8030"));
        options.put("base-url", "jdbc:mysql://localhost:9030");
        options.put("database", "test");
        options.put("username", "root");
        options.put("password", "");
        if (enabled) {
            options.put("sink.enable-2pc", true);
        }
        TableSinkFactoryContext context =
                new TableSinkFactoryContext(
                        CatalogTableUtil.buildSimpleTextTable(),
                        ReadonlyConfig.fromMap(options),
                        getClass().getClassLoader());
        SeaTunnelSink<?, ?, ?, ?> sink =
                new StarRocksSinkFactory().createSink(context).createSink();
        Assertions.assertEquals(enabled, sink.createAggregatedCommitter().isPresent());
        Assertions.assertEquals(enabled, sink.getCommitInfoSerializer().isPresent());
        Assertions.assertEquals(enabled, sink.getAggregatedCommitInfoSerializer().isPresent());
        if (enabled) {
            Assertions.assertDoesNotThrow(() -> sink.createAggregatedCommitter().get().abort(null));
        }
    }
}
