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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;

import java.util.Optional;

/**
 * Publishes Customer.io person upserts or events using a bounded Track API writer.
 *
 * <p>The table schema determines how native JSON attributes are encoded in each batch entry.
 */
public final class CustomerIOSink implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {
    private static final long serialVersionUID = 1L;

    private final CustomerIOTransport transport;
    private final boolean event;
    private final int batchSize;
    private final CatalogTable table;

    CustomerIOSink(ReadonlyConfig options, CatalogTable table) {
        transport = CustomerIOTransport.track(options);
        this.table = table;
        String operation = options.get(CustomerIOSourceOptions.OPERATION);
        if (!"person_identify".equals(operation) && !"person_event".equals(operation)) {
            throw CustomerIOTransport.invalid("operation must be person_identify or person_event");
        }
        event = "person_event".equals(operation);
        batchSize =
                CustomerIOTransport.integer(options, CustomerIOSourceOptions.BATCH_SIZE, 1, 500);
        SeaTunnelRowType schema = table.getSeaTunnelRowType();
        validateField(schema, "person_email", true, SqlType.STRING);
        if (event) {
            validateField(schema, "event_name", true, SqlType.STRING);
            validateField(schema, "event_id", false, SqlType.STRING);
            validateField(
                    schema,
                    "timestamp",
                    false,
                    SqlType.BIGINT,
                    SqlType.INT,
                    SqlType.SMALLINT,
                    SqlType.TINYINT);
        }
    }

    private static void validateField(
            SeaTunnelRowType schema, String name, boolean required, SqlType... accepted) {
        int index = schema.indexOf(name, false);
        if (index < 0 && !required) {
            return;
        }
        if (index >= 0) {
            for (SqlType type : accepted) {
                if (schema.getFieldType(index).getSqlType() == type) {
                    return;
                }
            }
        }
        throw CustomerIOTransport.invalid("sink requires a compatible " + name + " column");
    }

    @Override
    public String getPluginName() {
        return CustomerIOSourceOptions.NAME;
    }

    /**
     * Creates a bounded buffer using the supplied engine's row-error and flush hooks.
     *
     * <p>The worker owns the HTTP connection and reports deferred outcomes to its own sink context.
     */
    @Override
    public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
        return new CustomerIOWriter(
                transport, event, batchSize, table.getSeaTunnelRowType(), context);
    }

    @Override
    public Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.of(table);
    }
}
