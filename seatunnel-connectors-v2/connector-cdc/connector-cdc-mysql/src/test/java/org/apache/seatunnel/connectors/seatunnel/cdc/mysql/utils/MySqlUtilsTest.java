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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils;

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.CustomMySqlConnectionConfiguration;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.relational.TableId;

import java.sql.SQLException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

public class MySqlUtilsTest {

    @ParameterizedTest
    @CsvSource({
        "SHOW MASTER STATUS,    false, SHOW MASTER LOGS",
        "SHOW BINARY LOG STATUS, false, SHOW BINARY LOGS",
        "SHOW MASTER STATUS,    true,  SHOW BINARY LOGS"
    })
    void testOffsetQueries(String statusSql, boolean useBinaryLogs, String filesSql)
            throws SQLException {
        Configuration config =
                Configuration.create()
                        .with("database.hostname", "localhost")
                        .with(MySqlSourceConfigFactory.USE_BINARY_LOGS, useBinaryLogs)
                        .build();
        MySqlConnection jdbc = Mockito.mock(MySqlConnection.class);
        Mockito.when(jdbc.connectionConfig())
                .thenReturn(new CustomMySqlConnectionConfiguration(config));
        Mockito.when(jdbc.binaryLogStatusStatement()).thenReturn(statusSql);

        MySqlConnectionUtils.earliestBinlogOffset(jdbc);
        MySqlConnectionUtils.findBinlogOffsetBytimestamp(jdbc, null, 1000L);
        MySqlConnectionUtils.currentBinlogOffset(jdbc);

        InOrder queries = Mockito.inOrder(jdbc);
        queries.verify(jdbc).queryAndMap(eq(filesSql), any());
        queries.verify(jdbc).query(eq(filesSql), any(JdbcConnection.ResultSetConsumer.class));
        queries.verify(jdbc).queryAndMap(eq(statusSql), any());
    }

    @Test
    public void testSplitScanQuery() {
        String splitScanSQL =
                MySqlUtils.buildSplitScanQuery(
                        TableId.parse("db1.table1"),
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE}),
                        false,
                        false);
        Assertions.assertEquals(
                "SELECT * FROM `db1`.`table1` WHERE `id` >= ? AND NOT (`id` = ?) AND `id` <= ?",
                splitScanSQL);

        splitScanSQL =
                MySqlUtils.buildSplitScanQuery(
                        TableId.parse("db1.table1"),
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE}),
                        true,
                        true);
        Assertions.assertEquals("SELECT * FROM `db1`.`table1`", splitScanSQL);

        splitScanSQL =
                MySqlUtils.buildSplitScanQuery(
                        TableId.parse("db1.table1"),
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE}),
                        true,
                        false);
        Assertions.assertEquals(
                "SELECT * FROM `db1`.`table1` WHERE `id` <= ? AND NOT (`id` = ?)", splitScanSQL);

        splitScanSQL =
                MySqlUtils.buildSplitScanQuery(
                        TableId.parse("db1.table1"),
                        new SeaTunnelRowType(
                                new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE}),
                        false,
                        true);
        Assertions.assertEquals("SELECT * FROM `db1`.`table1` WHERE `id` >= ?", splitScanSQL);
    }
}
