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

package org.apache.seatunnel.connectors.seatunnel.jdbc.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import lombok.Builder;
import lombok.Data;

import java.io.Serializable;
import java.util.List;

@Data
@Builder
public class JdbcSinkConfig implements Serializable {
    private static final long serialVersionUID = 2L;

    private JdbcConnectionConfig jdbcConnectionConfig;
    private boolean isExactlyOnce;
    private String simpleSql;
    private String database;
    private String table;
    private List<String> primaryKeys;
    private boolean enableUpsert;
    @Builder.Default private boolean isPrimaryKeyUpdated = true;
    private boolean supportUpsertByInsertOnly;
    @Builder.Default private boolean upsertBatchKeyOrdered = false;
    private boolean useCopyStatement;
    private String updateConditionSql;
    @Builder.Default private boolean createIndex = true;
    @Builder.Default private OracleInsertMode oracleInsertMode = OracleInsertMode.CONVENTIONAL;

    public static JdbcSinkConfig of(ReadonlyConfig config) {
        JdbcSinkConfigBuilder builder = JdbcSinkConfig.builder();
        builder.jdbcConnectionConfig(JdbcConnectionConfig.of(config));
        builder.isExactlyOnce(config.get(JdbcSinkOptions.IS_EXACTLY_ONCE));
        config.getOptional(JdbcSinkOptions.PRIMARY_KEYS).ifPresent(builder::primaryKeys);
        config.getOptional(JdbcSinkOptions.DATABASE).ifPresent(builder::database);
        config.getOptional(JdbcSinkOptions.TABLE).ifPresent(builder::table);
        builder.enableUpsert(config.get(JdbcSinkOptions.ENABLE_UPSERT));
        builder.isPrimaryKeyUpdated(config.get(JdbcSinkOptions.IS_PRIMARY_KEY_UPDATED));
        builder.supportUpsertByInsertOnly(
                config.get(JdbcSinkOptions.SUPPORT_UPSERT_BY_INSERT_ONLY));
        builder.upsertBatchKeyOrdered(config.get(JdbcSinkOptions.UPSERT_BATCH_KEY_ORDERED));
        builder.simpleSql(config.get(JdbcSinkOptions.QUERY));
        builder.useCopyStatement(config.get(JdbcSinkOptions.USE_COPY_STATEMENT));
        config.getOptional(JdbcSinkOptions.UPDATE_CONDITION_SQL)
                .ifPresent(builder::updateConditionSql);
        builder.createIndex(config.get(JdbcSinkOptions.CREATE_INDEX));
        builder.oracleInsertMode(config.get(JdbcSinkOptions.ORACLE_INSERT_MODE));
        return builder.build();
    }

    public enum OracleInsertMode {
        CONVENTIONAL,
        APPEND_VALUES
    }
}
