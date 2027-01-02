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

package org.apache.seatunnel.connectors.seatunnel.neo4j.sink;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.neo4j.config.DriverBuilder;
import org.apache.seatunnel.connectors.seatunnel.neo4j.config.Neo4jSinkQueryInfo;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Query;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Transaction;
import org.neo4j.driver.TransactionWork;
import org.neo4j.driver.Value;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class Neo4jSinkWriterTest {

    @Test
    void oneByOneBindsNullAndNonNullParameters() throws IOException {
        DriverBuilder builder = mock(DriverBuilder.class);
        Driver driver = mock(Driver.class);
        Session session = mock(Session.class);
        Transaction transaction = mock(Transaction.class);
        when(builder.build()).thenReturn(driver);
        when(builder.getDatabase()).thenReturn("neo4j");
        when(driver.session(any(SessionConfig.class))).thenReturn(session);
        when(session.writeTransaction(any(TransactionWork.class)))
                .thenAnswer(
                        invocation ->
                                invocation.<TransactionWork<?>>getArgument(0).execute(transaction));

        Neo4jSinkQueryInfo queryInfo = mock(Neo4jSinkQueryInfo.class);
        when(queryInfo.getDriverBuilder()).thenReturn(builder);
        when(queryInfo.getQuery()).thenReturn("RETURN coalesce($name, 'unknown'), $id");
        Map<String, Object> positions = new HashMap<>();
        positions.put("name", 0);
        positions.put("id", 1);
        when(queryInfo.getQueryParamPosition()).thenReturn(positions);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name", "id"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});

        Neo4jSinkWriter writer = new Neo4jSinkWriter(queryInfo, rowType);
        try {
            writer.write(new SeaTunnelRow(new Object[] {null, 42}));
            ArgumentCaptor<Query> query = ArgumentCaptor.forClass(Query.class);
            verify(transaction).run(query.capture());
            Value parameters = query.getValue().parameters();
            assertTrue(parameters.containsKey("name"));
            assertTrue(parameters.get("name").isNull());
            assertEquals(42, parameters.get("id").asInt());
        } finally {
            writer.close();
        }
    }
}
