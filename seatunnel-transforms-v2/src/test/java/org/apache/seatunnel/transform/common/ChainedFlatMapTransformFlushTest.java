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

package org.apache.seatunnel.transform.common;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.transform.nlpmodel.llm.LLMMultiCatalogTransform;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

/** Flushing a chain releases every held row exactly once, in input order, through later rules. */
class ChainedFlatMapTransformFlushTest {

    @Test
    void flushRunsHeldRowsThroughTheFollowingRules() {
        BatchingTransform first = new BatchingTransform(2);
        BatchingTransform second = new BatchingTransform(3);
        ChainedFlatMapTransform chain = new ChainedFlatMapTransform(Arrays.asList(first, second));

        List<Object> released = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            released.addAll(values(chain.flatMap(row(i))));
        }
        // first released 1,2 and 3,4 into second; second released 1,2,3 and holds 4; first holds 5
        Assertions.assertEquals(Arrays.asList(1, 2, 3), released);

        released.addAll(values(chain.flush()));
        Assertions.assertEquals(Arrays.asList(1, 2, 3, 4, 5), released);
        Assertions.assertTrue(first.held.isEmpty());
        Assertions.assertTrue(second.held.isEmpty());
        Assertions.assertTrue(chain.flush().isEmpty());
    }

    @Test
    void flushOfRulesWithoutHeldRowsIsEmpty() {
        ChainedFlatMapTransform chain =
                new ChainedFlatMapTransform(
                        Arrays.asList(new BatchingTransform(1), new BatchingTransform(1)));
        Assertions.assertEquals(Collections.singletonList(1), values(chain.flatMap(row(1))));
        Assertions.assertTrue(chain.flush().isEmpty());
    }

    @Test
    void restoresReleasedFlatMapChainAndLlmIdentityRoutes() throws Exception {
        Object[] wrappers;
        try (InputStream fixture =
                getClass().getResourceAsStream("/llm/released-flatmap-wrappers.base64")) {
            Assertions.assertNotNull(fixture);
            wrappers =
                    SerializationUtils.deserialize(
                            Base64.getMimeDecoder().decode(fixture.readAllBytes()));
        }

        ChainedFlatMapTransform chain =
                Assertions.assertInstanceOf(ChainedFlatMapTransform.class, wrappers[0]);
        LLMMultiCatalogTransform llm =
                Assertions.assertInstanceOf(LLMMultiCatalogTransform.class, wrappers[1]);
        AbstractMultiCatalogMapTransform releasedWrapper = llm;
        for (String name : Arrays.asList("one", "two")) {
            SeaTunnelRow input = new SeaTunnelRow(new Object[] {name});
            input.setTableId(TablePath.of("test", name).toString());
            Assertions.assertEquals(Collections.singletonList(input), chain.flatMap(input));
            Assertions.assertEquals(input, releasedWrapper.map(input));
        }
        Assertions.assertTrue(chain.flush().isEmpty());
        Assertions.assertEquals(2, llm.getProducedCatalogTables().size());
    }

    private static SeaTunnelRow row(int value) {
        return new SeaTunnelRow(new Object[] {value});
    }

    private static List<Object> values(List<SeaTunnelRow> rows) {
        List<Object> values = new ArrayList<>(rows.size());
        for (SeaTunnelRow row : rows) {
            values.add(row.getField(0));
        }
        return values;
    }

    private static class BatchingTransform implements SeaTunnelFlatMapTransform<SeaTunnelRow> {
        private final int batchSize;
        private final List<SeaTunnelRow> held = new ArrayList<>();

        private BatchingTransform(int batchSize) {
            this.batchSize = batchSize;
        }

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            held.add(row);
            return held.size() < batchSize ? Collections.emptyList() : flush();
        }

        @Override
        public List<SeaTunnelRow> flush() {
            List<SeaTunnelRow> released = new ArrayList<>(held);
            held.clear();
            return released;
        }

        @Override
        public String getPluginName() {
            return "batching";
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }
    }
}
