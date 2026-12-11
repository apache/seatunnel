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
package org.apache.seatunnel.connectors.seatunnel.deepset;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import com.google.auto.service.AutoService;

/**
 * Registers the workspace Markdown sink with SeaTunnel's table factory SPI.
 *
 * <p>Factory discovery validates local options and schema without opening the provider connection.
 */
@AutoService(Factory.class)
public final class DeepsetSinkFactory
        implements TableSinkFactory<SeaTunnelRow, DeepsetState, Void, Void> {
    @Override
    public String factoryIdentifier() {
        return DeepsetSink.NAME;
    }

    @Override
    public OptionRule optionRule() {
        return DeepsetSinkOptions.rules();
    }

    @Override
    public TableSink<SeaTunnelRow, DeepsetState, Void, Void> createSink(
            TableSinkFactoryContext context) {
        return () ->
                new DeepsetSink(new DeepsetConfig(context.getOptions()), context.getCatalogTable());
    }
}
