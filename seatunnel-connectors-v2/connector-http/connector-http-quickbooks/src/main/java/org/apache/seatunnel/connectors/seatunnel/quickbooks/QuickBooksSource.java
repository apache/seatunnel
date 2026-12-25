/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.quickbooks;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitSource;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.util.Collections;
import java.util.List;

public class QuickBooksSource extends AbstractSingleSplitSource<SeaTunnelRow> {
    static final DecimalType MONEY = new DecimalType(38, 6);
    private final QuickBooksSourceOptions config;
    private final CatalogTable table;

    public QuickBooksSource(ReadonlyConfig options) {
        config = new QuickBooksSourceOptions(options);
        TableSchema.Builder schema = TableSchema.builder();
        schema.column(PhysicalColumn.of("id", BasicType.STRING_TYPE, 0, false, null, null));
        schema.column(PhysicalColumn.of("doc_number", BasicType.STRING_TYPE, 0, true, null, null));
        schema.column(PhysicalColumn.of("customer_id", BasicType.STRING_TYPE, 0, true, null, null));
        schema.column(PhysicalColumn.of("currency", BasicType.STRING_TYPE, 0, true, null, null));
        schema.column(
                PhysicalColumn.of("txn_date", LocalTimeType.LOCAL_DATE_TYPE, 0, true, null, null));
        schema.column(
                PhysicalColumn.of("due_date", LocalTimeType.LOCAL_DATE_TYPE, 0, true, null, null));
        schema.column(PhysicalColumn.of("total_amt", MONEY, 0, true, null, null));
        schema.column(PhysicalColumn.of("balance", MONEY, 0, true, null, null));
        table =
                CatalogTable.of(
                        TableIdentifier.of(getPluginName(), TablePath.DEFAULT),
                        schema.build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null);
    }

    @Override
    public String getPluginName() {
        return "QuickBooks";
    }

    @Override
    public void setJobContext(JobContext context) {
        if (context.getJobMode() != JobMode.BATCH) {
            throw new IllegalArgumentException("QuickBooks source only supports BATCH mode");
        }
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(table);
    }

    @Override
    public AbstractSingleSplitReader<SeaTunnelRow> createReader(SingleSplitReaderContext context) {
        return new QuickBooksSourceReader(config, table, context);
    }
}
