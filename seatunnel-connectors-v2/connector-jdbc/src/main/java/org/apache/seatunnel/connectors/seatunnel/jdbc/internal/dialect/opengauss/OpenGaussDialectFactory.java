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
package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.opengauss;

import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectFactory;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresDialectFactory;

import com.google.auto.service.AutoService;

import javax.annotation.Nonnull;

@AutoService(JdbcDialectFactory.class)
public class OpenGaussDialectFactory extends PostgresDialectFactory {

    @Override
    public String dialectFactoryName() {
        return DatabaseIdentifier.OPENGAUSS;
    }

    @Override
    public boolean acceptsURL(String url) {
        return url.startsWith("jdbc:opengauss:");
    }

    @Override
    public JdbcDialect create() {
        return new OpenGaussDialect();
    }

    @Override
    public JdbcDialect create(@Nonnull String compatibleMode, String fieldIde) {
        return new OpenGaussDialect();
    }

    /**
     * {@code JdbcDialectLoader#load} creates dialects through this variant, which {@link
     * PostgresDialectFactory} overrides to return Postgres dialects. Without this override
     * openGauss would get the Postgres upsert, which it does not support.
     *
     * <p>This separate entry must also reject the JDBC-only PostgreSQL vector choice instead of
     * silently accepting it without the PostgreSQL factory's native-mapping guard.
     */
    @Override
    public JdbcDialect create(
            @Nonnull String compatibleMode,
            String fieldIde,
            JdbcConnectionConfig jdbcConnectionConfig) {
        if (jdbcConnectionConfig != null && jdbcConnectionConfig.isPostgresNativeVectorMapping()) {
            throw new IllegalArgumentException(
                    "postgres.vector_mapping=native is supported only by the PostgreSQL JDBC factory; matched "
                            + dialectFactoryName());
        }
        boolean numericSpecialValueAsNull =
                jdbcConnectionConfig != null && jdbcConnectionConfig.isNumericSpecialValueAsNull();
        return new OpenGaussDialect(fieldIde, numericSpecialValueAsNull);
    }
}
