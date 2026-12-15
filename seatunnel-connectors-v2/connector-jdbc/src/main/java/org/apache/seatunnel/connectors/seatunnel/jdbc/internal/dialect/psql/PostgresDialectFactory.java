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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectFactory;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psqllow.PostgresLowDialect;

import com.google.auto.service.AutoService;

import javax.annotation.Nonnull;

import java.util.Optional;

@AutoService(JdbcDialectFactory.class)
public class PostgresDialectFactory implements JdbcDialectFactory {
    @Override
    public String dialectFactoryName() {
        return DatabaseIdentifier.POSTGRESQL;
    }

    @Override
    public boolean acceptsURL(String url) {
        return url.startsWith("jdbc:postgresql:");
    }

    @Override
    public JdbcDialect create() {
        throw new UnsupportedOperationException(
                "Can't create JdbcDialect without compatible mode for Postgres");
    }

    @Override
    public JdbcDialect create(@Nonnull String compatibleMode, String fieldIde) {
        if ("postgresLow".equalsIgnoreCase(compatibleMode)) {
            return new PostgresLowDialect(fieldIde);
        }
        return new PostgresDialect(fieldIde);
    }

    /**
     * Applies the JDBC-only schema choice using the factory actually selected by the loader. Vendor
     * factories inheriting this implementation cannot opt in through a raw PostgreSQL dialect.
     */
    @Override
    public JdbcDialect create(
            @Nonnull String compatibleMode,
            String fieldIde,
            JdbcConnectionConfig jdbcConnectionConfig) {
        // Inherited vendor factories can return a raw PostgresDialect. Use the actual matched
        // factory identity, not the returned dialect name or URL, to authorize native mapping.
        boolean nativeVectorMapping =
                jdbcConnectionConfig != null
                        && jdbcConnectionConfig.isPostgresNativeVectorMapping();
        if (nativeVectorMapping
                && !DatabaseIdentifier.POSTGRESQL.equalsIgnoreCase(dialectFactoryName())) {
            throw new IllegalArgumentException(
                    "postgres.vector_mapping=native is supported only by the PostgreSQL JDBC factory; matched "
                            + dialectFactoryName());
        }
        boolean numericSpecialValueAsNull =
                jdbcConnectionConfig != null && jdbcConnectionConfig.isNumericSpecialValueAsNull();
        if ("postgresLow".equalsIgnoreCase(compatibleMode)) {
            return nativeVectorMapping
                    ? new NativeVectorLowDialect(fieldIde, numericSpecialValueAsNull)
                    : new PostgresLowDialect(fieldIde, numericSpecialValueAsNull);
        }
        return new PostgresDialect(fieldIde, numericSpecialValueAsNull, nativeVectorMapping);
    }

    /**
     * Opted-in low-version dialect without changing the legacy low dialect's serialized member set.
     * This static class captures no factory and retains the existing no-upsert SQL contract.
     */
    private static final class NativeVectorLowDialect extends PostgresDialect {
        private static final long serialVersionUID = 1L;

        private NativeVectorLowDialect(String fieldIde, boolean numericSpecialValueAsNull) {
            super(fieldIde, numericSpecialValueAsNull, true);
        }

        /**
         * PostgreSQL low mode cannot use ON CONFLICT, including when vector mapping is enabled.
         * Preserve the established fallback to non-upsert writing.
         */
        @Override
        public Optional<String> getUpsertStatement(
                String database, String tableName, String[] fieldNames, String[] pkNames) {
            return Optional.empty();
        }
    }
}
