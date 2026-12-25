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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect;

import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.converter.TypeConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.JdbcRowConverter;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Verifies adding reader-session validation does not break existing external range dialects. */
public class JdbcDialectStringRangeSplitTest {

    @Test
    public void testDefaultReaderSessionValidationPreservesExternalRangeDialectBehavior()
            throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();

        assertTrue(dialect.validateStringRangeSplitSession(null).isSafe());
    }

    @Test
    public void testDefaultGetResultSetMetaDataReturnsUsableSnapshotAfterClose() throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        when(connection.prepareStatement("SELECT 1")).thenReturn(statement);
        when(statement.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnCount()).thenReturn(1);
        when(metadata.getColumnLabel(1)).thenReturn("id");
        when(metadata.getColumnTypeName(1)).thenReturn("INT");
        when(metadata.getPrecision(1)).thenReturn(11);
        when(metadata.getScale(1)).thenReturn(0);

        ResultSetMetaData actual = dialect.getResultSetMetaData(connection, "SELECT 1");

        verify(statement).close();
        assertEquals(1, actual.getColumnCount());
        assertEquals("id", actual.getColumnLabel(1));
        assertEquals("INT", actual.getColumnTypeName(1));
        assertEquals(11, actual.getPrecision(1));
        assertEquals(0, actual.getScale(1));
    }

    @Test
    public void testDefaultGetResultSetMetaDataClosesStatementOnFailure() throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement("SELECT 1")).thenReturn(statement);
        when(statement.getMetaData()).thenThrow(new SQLException("metadata failed"));

        assertThrows(
                SQLException.class, () -> dialect.getResultSetMetaData(connection, "SELECT 1"));
        verify(statement).close();
    }

    @Test
    public void testDefaultGetCollationSequenceClosesStatementAndResultSet() throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true, true, false);
        when(resultSet.getString("char_val")).thenReturn("a", "b");

        assertEquals("ab", dialect.getCollationSequence(connection, ""));

        verify(resultSet).close();
        verify(statement).close();
    }

    @Test
    public void testDefaultGetCollationSequenceClosesResourcesWhenReadFails() throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(resultSet);
        when(resultSet.next()).thenThrow(new SQLException("read failed"));

        assertThrows(RuntimeException.class, () -> dialect.getCollationSequence(connection, ""));

        verify(resultSet).close();
        verify(statement).close();
    }

    @Test
    public void testDefaultGetCollationSequenceClosesStatementWhenExecuteFails() throws Exception {
        JdbcDialect dialect = new ExternalRangeDialect();
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenThrow(new SQLException("execute failed"));

        assertThrows(RuntimeException.class, () -> dialect.getCollationSequence(connection, ""));

        verify(statement).close();
    }

    /**
     * SQLite invalidates a ResultSetMetaData object once its statement is closed ("inconsistent
     * internal state"), so this guards that the default helper still returns readable metadata
     * through a real driver, not only through mocks.
     */
    @Test
    public void testDefaultGetResultSetMetaDataIsUsableAfterCloseWithSqlite() throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite::memory:")) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("CREATE TABLE t (id INTEGER, name VARCHAR(10))");
            }
            JdbcDialect dialect = new ExternalRangeDialect();

            ResultSetMetaData metadata =
                    dialect.getResultSetMetaData(connection, "SELECT id, name FROM t");

            assertEquals(2, metadata.getColumnCount());
            assertEquals("id", metadata.getColumnLabel(1));
            assertEquals("name", metadata.getColumnLabel(2));
            assertEquals("INTEGER", metadata.getColumnTypeName(1));
            assertEquals("VARCHAR", metadata.getColumnTypeName(2));
        }
    }

    private static final class ExternalRangeDialect implements JdbcDialect {

        @Override
        public String dialectName() {
            return "external";
        }

        @Override
        public JdbcRowConverter getRowConverter() {
            return null;
        }

        @Override
        public TypeConverter<BasicTypeDefine> getTypeConverter() {
            return null;
        }

        @Override
        public JdbcDialectTypeMapper getJdbcDialectTypeMapper() {
            return null;
        }

        @Override
        public Optional<String> getUpsertStatement(
                String database, String tableName, String[] fieldNames, String[] pkNames) {
            return Optional.empty();
        }

        @Override
        public boolean supportStringRangeSplit() {
            return true;
        }
    }
}
