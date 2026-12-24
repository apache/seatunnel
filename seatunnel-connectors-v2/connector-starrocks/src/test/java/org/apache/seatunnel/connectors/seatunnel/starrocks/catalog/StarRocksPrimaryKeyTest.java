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

package org.apache.seatunnel.connectors.seatunnel.starrocks.catalog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

public class StarRocksPrimaryKeyTest {

    @Test
    public void testPrimaryKeyLookupBindsNames() throws Exception {
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement statement = Mockito.mock(PreparedStatement.class);
        ResultSet resultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(Mockito.anyString())).thenReturn(statement);
        Mockito.when(statement.executeQuery()).thenReturn(resultSet);

        StarRocksCatalog catalog =
                new StarRocksCatalog("c", "u", "p", "jdbc:mysql://localhost:9030/", "");
        Field conn = StarRocksCatalog.class.getDeclaredField("conn");
        conn.setAccessible(true);
        conn.set(catalog, connection);

        Assertions.assertFalse(catalog.getPrimaryKey("db'x", "t' OR '1'='1").isPresent());

        Mockito.verify(statement).setString(1, "db'x");
        Mockito.verify(statement).setString(2, "t' OR '1'='1");
    }
}
