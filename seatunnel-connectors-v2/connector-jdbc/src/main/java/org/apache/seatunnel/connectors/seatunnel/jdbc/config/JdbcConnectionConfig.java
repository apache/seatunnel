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
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresJdbcOptions;

import lombok.Getter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@Getter
public class JdbcConnectionConfig implements Serializable {
    private static final long serialVersionUID = 2L;

    /**
     * Explicit PostgreSQL JDBC schema choice; false also preserves older serialized configs. The
     * matched dialect factory decides whether native vectors are supported.
     */
    private boolean postgresNativeVectorMapping;

    private String url;
    private String driverName;
    private String compatibleMode;
    private int connectionCheckTimeoutSeconds =
            JdbcCommonOptions.CONNECTION_CHECK_TIMEOUT_SEC.defaultValue();
    private int maxRetries = JdbcSinkOptions.MAX_RETRIES.defaultValue();
    private String username;
    private String password;
    private String query;

    private boolean autoCommit = JdbcSinkOptions.AUTO_COMMIT.defaultValue();

    private int batchSize = JdbcSinkOptions.BATCH_SIZE.defaultValue();

    private long batchIntervalMs = JdbcSinkOptions.BATCH_INTERVAL_MS.defaultValue();

    private boolean isExactlyOnce = JdbcSinkOptions.IS_EXACTLY_ONCE.defaultValue();

    private String xaDataSourceClassName;

    private boolean decimalTypeNarrowing = JdbcCommonOptions.DECIMAL_TYPE_NARROWING.defaultValue();
    private boolean intTypeNarrowing = JdbcCommonOptions.INT_TYPE_NARROWING.defaultValue();
    private boolean numericSpecialValueAsNull =
            JdbcSourceOptions.NUMERIC_SPECIAL_VALUE_AS_NULL.defaultValue();

    private int maxCommitAttempts = JdbcSinkOptions.MAX_COMMIT_ATTEMPTS.defaultValue();

    private int transactionTimeoutSec = JdbcSinkOptions.TRANSACTION_TIMEOUT_SEC.defaultValue();

    private int socketTimeoutMs = JdbcCommonOptions.SOCKET_TIMEOUT_MS.defaultValue();

    private int connectTimeoutMs = JdbcCommonOptions.CONNECT_TIMEOUT_MS.defaultValue();

    private boolean useKerberos = JdbcCommonOptions.USE_KERBEROS.defaultValue();

    private String kerberosPrincipal;

    private String kerberosKeytabPath;

    private String krb5Path = JdbcCommonOptions.KRB5_PATH.defaultValue();

    private String dialect = JdbcCommonOptions.DIALECT.defaultValue();

    private Map<String, String> properties;
    private String region;
    private String accessKeyId;
    private String secretAccessKey;

    private boolean handleBlobAsString = JdbcCommonOptions.HANDLE_BLOB_AS_STRING.defaultValue();

    public static JdbcConnectionConfig of(ReadonlyConfig config) {
        JdbcConnectionConfig.Builder builder = JdbcConnectionConfig.builder();
        builder.url(config.get(JdbcCommonOptions.URL));
        builder.postgresNativeVectorMapping(
                config.get(PostgresJdbcOptions.VECTOR_MAPPING)
                        == PostgresJdbcOptions.VectorMapping.NATIVE);
        builder.compatibleMode(config.get(JdbcCommonOptions.COMPATIBLE_MODE));
        builder.driverName(config.get(JdbcCommonOptions.DRIVER));
        builder.autoCommit(config.get(JdbcSinkOptions.AUTO_COMMIT));
        builder.maxRetries(config.get(JdbcSinkOptions.MAX_RETRIES));
        builder.connectionCheckTimeoutSeconds(
                config.get(JdbcCommonOptions.CONNECTION_CHECK_TIMEOUT_SEC));
        builder.socketTimeoutMs(config.get(JdbcCommonOptions.SOCKET_TIMEOUT_MS));
        builder.connectTimeoutMs(config.get(JdbcCommonOptions.CONNECT_TIMEOUT_MS));
        builder.batchSize(config.get(JdbcSinkOptions.BATCH_SIZE));
        builder.batchIntervalMs(config.get(JdbcSinkOptions.BATCH_INTERVAL_MS));
        builder.handleBlobAsString(config.get(JdbcCommonOptions.HANDLE_BLOB_AS_STRING));
        builder.isExactlyOnce(config.get(JdbcSinkOptions.IS_EXACTLY_ONCE));
        if (config.get(JdbcSinkOptions.IS_EXACTLY_ONCE)) {
            builder.xaDataSourceClassName(config.get(JdbcSinkOptions.XA_DATA_SOURCE_CLASS_NAME));
            builder.maxCommitAttempts(config.get(JdbcSinkOptions.MAX_COMMIT_ATTEMPTS));
            builder.transactionTimeoutSec(config.get(JdbcSinkOptions.TRANSACTION_TIMEOUT_SEC));
            builder.maxRetries(0);
        }
        if (config.get(JdbcCommonOptions.USE_KERBEROS)) {
            builder.useKerberos(config.get(JdbcCommonOptions.USE_KERBEROS));
            builder.kerberosPrincipal(config.get(JdbcCommonOptions.KERBEROS_PRINCIPAL));
            builder.kerberosKeytabPath(config.get(JdbcCommonOptions.KERBEROS_KEYTAB_PATH));
            builder.krb5Path(config.get(JdbcCommonOptions.KRB5_PATH));
        }
        config.getOptional(JdbcCommonOptions.USERNAME).ifPresent(builder::username);
        config.getOptional(JdbcCommonOptions.PASSWORD).ifPresent(builder::password);
        config.getOptional(JdbcCommonOptions.PROPERTIES).ifPresent(builder::properties);
        config.getOptional(JdbcCommonOptions.DECIMAL_TYPE_NARROWING)
                .ifPresent(builder::decimalTypeNarrowing);
        config.getOptional(JdbcCommonOptions.INT_TYPE_NARROWING)
                .ifPresent(builder::intTypeNarrowing);
        config.getOptional(JdbcSourceOptions.NUMERIC_SPECIAL_VALUE_AS_NULL)
                .ifPresent(builder::numericSpecialValueAsNull);
        config.getOptional(JdbcCommonOptions.DIALECT).ifPresent(builder::dialect);
        config.getOptional(JdbcCommonOptions.ACCESS_KEY_ID).ifPresent(builder::accessKeyId);
        config.getOptional(JdbcCommonOptions.SECRET_ACCESS_KEY).ifPresent(builder::secretAccessKey);
        config.getOptional(JdbcCommonOptions.REGION).ifPresent(builder::region);

        return builder.build();
    }

    /**
     * Carries only the new type-mapping choice at preparation sites that previously passed no
     * connection config. In particular, do not activate previously unused numeric or BLOB policies
     * while enabling vector discovery and sink DDL. Legacy mode returns null so existing and
     * third-party factories observe exactly the same absent preparation config as before.
     *
     * @return a native-vector-only config, or null for the established preparation behavior
     */
    public JdbcConnectionConfig forTypeMapping() {
        return postgresNativeVectorMapping
                ? builder().postgresNativeVectorMapping(true).build()
                : null;
    }

    public Optional<String> getUsername() {
        return Optional.ofNullable(username);
    }

    public Optional<String> getPassword() {
        return Optional.ofNullable(password);
    }

    public Optional<Integer> getTransactionTimeoutSec() {
        return transactionTimeoutSec < 0 ? Optional.empty() : Optional.of(transactionTimeoutSec);
    }

    public static JdbcConnectionConfig.Builder builder() {
        return new JdbcConnectionConfig.Builder();
    }

    public static final class Builder {
        private boolean postgresNativeVectorMapping;
        private String url;
        private String driverName;
        private String compatibleMode;
        private int connectionCheckTimeoutSeconds =
                JdbcCommonOptions.CONNECTION_CHECK_TIMEOUT_SEC.defaultValue();
        private int maxRetries = JdbcSinkOptions.MAX_RETRIES.defaultValue();
        private String username;
        private String password;
        private String query;
        private boolean autoCommit = JdbcSinkOptions.AUTO_COMMIT.defaultValue();
        private int batchSize = JdbcSinkOptions.BATCH_SIZE.defaultValue();
        private long batchIntervalMs = JdbcSinkOptions.BATCH_INTERVAL_MS.defaultValue();
        private boolean isExactlyOnce = JdbcSinkOptions.IS_EXACTLY_ONCE.defaultValue();
        private String xaDataSourceClassName;
        private boolean decimalTypeNarrowing =
                JdbcCommonOptions.DECIMAL_TYPE_NARROWING.defaultValue();
        private boolean intTypeNarrowing = JdbcCommonOptions.INT_TYPE_NARROWING.defaultValue();
        private boolean numericSpecialValueAsNull =
                JdbcSourceOptions.NUMERIC_SPECIAL_VALUE_AS_NULL.defaultValue();
        private boolean handleBlobAsString = JdbcCommonOptions.HANDLE_BLOB_AS_STRING.defaultValue();
        private int maxCommitAttempts = JdbcSinkOptions.MAX_COMMIT_ATTEMPTS.defaultValue();
        private int transactionTimeoutSec = JdbcSinkOptions.TRANSACTION_TIMEOUT_SEC.defaultValue();
        private int socketTimeoutMs = JdbcCommonOptions.SOCKET_TIMEOUT_MS.defaultValue();
        private int connectTimeoutMs = JdbcCommonOptions.CONNECT_TIMEOUT_MS.defaultValue();
        private Map<String, String> properties;
        public boolean useKerberos = JdbcCommonOptions.USE_KERBEROS.defaultValue();
        public String kerberosPrincipal;
        public String kerberosKeytabPath;
        public String krb5Path = JdbcCommonOptions.KRB5_PATH.defaultValue();
        public String dialect = JdbcCommonOptions.DIALECT.defaultValue();
        private String region;
        private String accessKeyId;
        private String secretAccessKey;

        private Builder() {}

        /**
         * Carries an explicit native-vector request to the matched PostgreSQL JDBC factory. Other
         * factory identities must not inherit native mapping from PostgreSQL implementation
         * classes.
         */
        public Builder postgresNativeVectorMapping(boolean enabled) {
            this.postgresNativeVectorMapping = enabled;
            return this;
        }

        public Builder url(String url) {
            this.url = url;
            return this;
        }

        public Builder driverName(String driverName) {
            this.driverName = driverName;
            return this;
        }

        public Builder compatibleMode(String compatibleMode) {
            this.compatibleMode = compatibleMode;
            return this;
        }

        public Builder connectionCheckTimeoutSeconds(int connectionCheckTimeoutSeconds) {
            this.connectionCheckTimeoutSeconds = connectionCheckTimeoutSeconds;
            return this;
        }

        public Builder decimalTypeNarrowing(boolean decimalTypeNarrowing) {
            this.decimalTypeNarrowing = decimalTypeNarrowing;
            return this;
        }

        public Builder intTypeNarrowing(boolean intTypeNarrowing) {
            this.intTypeNarrowing = intTypeNarrowing;
            return this;
        }

        public Builder numericSpecialValueAsNull(boolean numericSpecialValueAsNull) {
            this.numericSpecialValueAsNull = numericSpecialValueAsNull;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder username(String username) {
            this.username = username;
            return this;
        }

        public Builder password(String password) {
            this.password = password;
            return this;
        }

        public Builder query(String query) {
            this.query = query;
            return this;
        }

        public Builder autoCommit(boolean autoCommit) {
            this.autoCommit = autoCommit;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder batchIntervalMs(long batchIntervalMs) {
            this.batchIntervalMs = batchIntervalMs;
            return this;
        }

        public Builder xaDataSourceClassName(String xaDataSourceClassName) {
            this.xaDataSourceClassName = xaDataSourceClassName;
            return this;
        }

        public Builder isExactlyOnce(boolean isExactlyOnce) {
            this.isExactlyOnce = isExactlyOnce;
            return this;
        }

        public Builder maxCommitAttempts(int maxCommitAttempts) {
            this.maxCommitAttempts = maxCommitAttempts;
            return this;
        }

        public Builder transactionTimeoutSec(int transactionTimeoutSec) {
            this.transactionTimeoutSec = transactionTimeoutSec;
            return this;
        }

        public Builder socketTimeoutMs(int socketTimeoutMs) {
            this.socketTimeoutMs = socketTimeoutMs;
            return this;
        }

        public Builder connectTimeoutMs(int connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs;
            return this;
        }

        public Builder useKerberos(boolean useKerberos) {
            this.useKerberos = useKerberos;
            return this;
        }

        public Builder kerberosPrincipal(String kerberosPrincipal) {
            this.kerberosPrincipal = kerberosPrincipal;
            return this;
        }

        public Builder kerberosKeytabPath(String kerberosKeytabPath) {
            this.kerberosKeytabPath = kerberosKeytabPath;
            return this;
        }

        public Builder krb5Path(String krb5Path) {
            this.krb5Path = krb5Path;
            return this;
        }

        public Builder dialect(String dialect) {
            this.dialect = dialect;
            return this;
        }

        public Builder properties(Map<String, String> properties) {
            this.properties = properties;
            return this;
        }

        public Builder handleBlobAsString(boolean handleBlobAsString) {
            this.handleBlobAsString = handleBlobAsString;
            return this;
        }

        public Builder region(String region) {
            this.region = region;
            return this;
        }

        public Builder accessKeyId(String accessKeyId) {
            this.accessKeyId = accessKeyId;
            return this;
        }

        public Builder secretAccessKey(String secretAccessKey) {
            this.secretAccessKey = secretAccessKey;
            return this;
        }

        public JdbcConnectionConfig build() {
            JdbcConnectionConfig jdbcConnectionConfig = new JdbcConnectionConfig();
            jdbcConnectionConfig.postgresNativeVectorMapping = this.postgresNativeVectorMapping;
            jdbcConnectionConfig.batchSize = this.batchSize;
            jdbcConnectionConfig.batchIntervalMs = this.batchIntervalMs;
            jdbcConnectionConfig.driverName = this.driverName;
            jdbcConnectionConfig.compatibleMode = this.compatibleMode;
            jdbcConnectionConfig.maxRetries = this.maxRetries;
            jdbcConnectionConfig.password = this.password;
            jdbcConnectionConfig.connectionCheckTimeoutSeconds = this.connectionCheckTimeoutSeconds;
            jdbcConnectionConfig.url = this.url;
            jdbcConnectionConfig.autoCommit = this.autoCommit;
            jdbcConnectionConfig.username = this.username;
            jdbcConnectionConfig.transactionTimeoutSec = this.transactionTimeoutSec;
            jdbcConnectionConfig.socketTimeoutMs = this.socketTimeoutMs;
            jdbcConnectionConfig.connectTimeoutMs = this.connectTimeoutMs;
            jdbcConnectionConfig.maxCommitAttempts = this.maxCommitAttempts;
            jdbcConnectionConfig.isExactlyOnce = this.isExactlyOnce;
            jdbcConnectionConfig.xaDataSourceClassName = this.xaDataSourceClassName;
            jdbcConnectionConfig.decimalTypeNarrowing = this.decimalTypeNarrowing;
            jdbcConnectionConfig.intTypeNarrowing = this.intTypeNarrowing;
            jdbcConnectionConfig.numericSpecialValueAsNull = this.numericSpecialValueAsNull;
            jdbcConnectionConfig.handleBlobAsString = this.handleBlobAsString;
            jdbcConnectionConfig.useKerberos = this.useKerberos;
            jdbcConnectionConfig.kerberosPrincipal = this.kerberosPrincipal;
            jdbcConnectionConfig.kerberosKeytabPath = this.kerberosKeytabPath;
            jdbcConnectionConfig.krb5Path = this.krb5Path;
            jdbcConnectionConfig.dialect = this.dialect;
            jdbcConnectionConfig.properties =
                    this.properties == null ? new HashMap<>() : this.properties;

            jdbcConnectionConfig.region = this.region;
            jdbcConnectionConfig.accessKeyId = this.accessKeyId;
            jdbcConnectionConfig.secretAccessKey = this.secretAccessKey;
            return jdbcConnectionConfig;
        }
    }

    public boolean isHandleBlobAsString() {
        return handleBlobAsString;
    }

    public void setHandleBlobAsString(boolean handleBlobAsString) {
        this.handleBlobAsString = handleBlobAsString;
    }
}
