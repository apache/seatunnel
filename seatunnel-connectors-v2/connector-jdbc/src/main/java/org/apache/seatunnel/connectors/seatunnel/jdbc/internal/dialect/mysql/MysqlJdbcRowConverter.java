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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql;

import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.AbstractJdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcFieldTypeUtils;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

public class MysqlJdbcRowConverter extends AbstractJdbcRowConverter {

    // Preserve the serialization identity from before the string-read hook was introduced.
    private static final long serialVersionUID = 7506423914017329444L;

    @Override
    public String converterName() {
        return DatabaseIdentifier.MYSQL;
    }

    /**
     * Reads declared Strings once while keeping converter subclasses on their existing cursor and
     * metadata contract.
     */
    @Override
    protected String readString(ResultSet rs, int resultSetIndex) throws SQLException {
        if (getClass() == MysqlJdbcRowConverter.class && hasStringColumnClass(rs, resultSetIndex)) {
            return rs.getString(resultSetIndex);
        }
        return super.readString(rs, resultSetIndex);
    }

    @Override
    protected LocalTime readTime(ResultSet rs, int resultSetIndex) throws SQLException {
        return JdbcFieldTypeUtils.getLocalTime(rs, resultSetIndex);
    }

    @Override
    protected void writeTime(PreparedStatement statement, int index, LocalTime time)
            throws SQLException {
        // Write to time column using timestamp retains milliseconds
        statement.setTimestamp(
                index, java.sql.Timestamp.valueOf(LocalDateTime.of(LocalDate.now(), time)));
    }

    /** Binds DATETIME fields without interpreting them in the JVM default time zone. */
    @Override
    protected void writeTimestamp(PreparedStatement statement, int index, LocalDateTime value)
            throws SQLException {
        statement.setObject(index, value);
    }

    /**
     * Metadata is optional; the original getters still propagate data-access errors on fallback.
     */
    private static boolean hasStringColumnClass(ResultSet rs, int index) {
        try {
            ResultSetMetaData metadata = rs.getMetaData();
            return metadata != null
                    && String.class.getName().equals(metadata.getColumnClassName(index));
        } catch (SQLException e) {
            return false;
        }
    }
}
