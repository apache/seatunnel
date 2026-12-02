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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import com.google.auto.service.AutoService;

/**
 * Registers the CRM Analytics destination and its native options with SeaTunnel.
 *
 * <p>Input field order comes from the upstream catalog table.
 */
@AutoService(Factory.class)
public final class TableauSinkFactory
        implements TableSinkFactory<SeaTunnelRow, TableauState, TableauUpload, Void> {
    @Override
    public String factoryIdentifier() {
        return TableauSink.NAME;
    }

    @Override
    public OptionRule optionRule() {
        return TableauSinkOptions.rules();
    }

    @Override
    public TableSink<SeaTunnelRow, TableauState, TableauUpload, Void> createSink(
            TableSinkFactoryContext context) {
        TableauConfig options = new TableauConfig(context.getOptions());
        SeaTunnelRowType schema = context.getCatalogTable().getSeaTunnelRowType();
        return () -> new TableauSink(options, schema);
    }
}
