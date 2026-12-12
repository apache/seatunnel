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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.cockroachdb;

import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresJdbcRowConverter;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Reuses PostgreSQL values without issuing metadata queries while a read cursor is open. */
public class CockroachDBRowConverter extends PostgresJdbcRowConverter {
    @Override
    public String converterName() {
        return DatabaseIdentifier.COCKROACHDB;
    }

    @Override
    protected void setJsonOrUuid(
            PreparedStatement statement, int index, String sourceType, String value)
            throws SQLException {
        statement.setString(index, value);
    }

    @Override
    protected String getStringColumnType(
            ResultSet rs, TableSchema tableSchema, SeaTunnelRowType typeInfo, int fieldIndex) {
        // pgjdbc's getColumnTypeName performs a catalog query to detect serial columns.
        // CockroachDB does not allow that second query while a cursor is suspended. Use
        // schema discovery instead; an explicit schema without sourceType is a plain STRING.
        return tableSchema.getColumn(typeInfo.getFieldName(fieldIndex)).getSourceType();
    }
}
