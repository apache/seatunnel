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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.Batch;
import org.apache.seatunnel.connectors.seatunnel.databrickslakehouse.LakehouseWrite.State;

import com.google.auto.service.AutoService;

/**
 * Registers the Databricks Lakehouse sink with SeaTunnel's connector factory.
 *
 * <p>The sink uses the actual upstream catalog schema to build its typed projection.
 */
@AutoService(Factory.class)
public final class DatabricksLakehouseSinkFactory
        implements TableSinkFactory<SeaTunnelRow, State, Batch, Batch> {
    @Override
    public String factoryIdentifier() {
        return DatabricksLakehouseSink.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return DatabricksLakehouseSinkOptions.rule();
    }

    @Override
    public TableSink<SeaTunnelRow, State, Batch, Batch> createSink(
            TableSinkFactoryContext context) {
        return () -> new DatabricksLakehouseSink(context.getOptions(), context.getCatalogTable());
    }
}
