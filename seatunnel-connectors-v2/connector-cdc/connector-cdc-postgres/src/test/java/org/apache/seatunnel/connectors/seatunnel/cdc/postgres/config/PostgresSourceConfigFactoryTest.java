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

package org.apache.seatunnel.connectors.seatunnel.cdc.postgres.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.SingleChoiceOption;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.option.JdbcSourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.PostgresIncrementalSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.postgres.source.PostgresSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

/** Tests the PG-base-backed PostgreSQL source config factory behavior that must stay compatible. */
public class PostgresSourceConfigFactoryTest {

    private static final String VALID_URL = "jdbc:postgresql://localhost:5432/postgres_cdc";

    @ParameterizedTest
    @MethodSource("nonblankUrls")
    public void shouldAcceptNonblankUrlWithoutChangingValue(String key, String value) {
        Map<String, Object> config = validFactoryConfig();
        config.remove("url");
        config.put(key, value);

        ReadonlyConfig readonlyConfig =
                Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));

        // Factory validation must not trim a supplied URL or test connectivity.
        Assertions.assertEquals(value, readonlyConfig.get(JdbcCommonOptions.URL));
    }

    private static Stream<Arguments> nonblankUrls() {
        return Stream.of("url", "base-url")
                .flatMap(
                        key ->
                                Stream.of(VALID_URL, " \t" + VALID_URL + " \r\n")
                                        .map(value -> Arguments.of(key, value)));
    }

    @ParameterizedTest
    @MethodSource("blankUrls")
    public void shouldRejectBlankUrl(String key, String value) {
        Map<String, Object> config = validFactoryConfig();
        config.remove("url");
        config.put(key, value);

        assertInvalidUrl(config);
    }

    private static Stream<Arguments> blankUrls() {
        return Stream.of("url", "base-url")
                .flatMap(
                        key ->
                                Stream.of("", " ", "\t", "\n", " \t\r\n ")
                                        .map(value -> Arguments.of(key, value)));
    }

    @Test
    public void shouldRejectMissingUrl() {
        Map<String, Object> config = validFactoryConfig();
        config.remove("url");

        assertInvalidUrl(config);
    }

    @Test
    public void shouldPreferCanonicalUrlOverBlankFallback() {
        Map<String, Object> config = validFactoryConfig();
        config.put("base-url", " ");

        ReadonlyConfig readonlyConfig =
                Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));

        Assertions.assertEquals(VALID_URL, readonlyConfig.get(JdbcCommonOptions.URL));
    }

    @Test
    public void shouldRejectBlankCanonicalUrlWithValidFallback() {
        Map<String, Object> config = validFactoryConfig();
        config.put("url", " \t ");
        config.put("base-url", VALID_URL);

        assertInvalidUrl(config);
    }

    @Test
    public void shouldAcceptUrlWithTablePattern() {
        Map<String, Object> config = validFactoryConfig();
        config.remove("table-names");
        config.put("table-pattern", "postgres_cdc\\.inventory\\..*");

        Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));
    }

    private Map<String, Object> validFactoryConfig() {
        Map<String, Object> config = new HashMap<>();
        config.put("url", VALID_URL);
        config.put("username", "test-user");
        config.put("password", "test-password");
        config.put("table-names", Collections.singletonList("postgres_cdc.inventory.orders"));
        return config;
    }

    private ReadonlyConfig validateFactoryConfig(Map<String, Object> config) {
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(config);
        OptionRule rule = new PostgresIncrementalSourceFactory().optionRule();
        ConfigValidator.validateUnknownKeys(readonlyConfig, rule, "Postgres-CDC");
        ConfigValidator.of(readonlyConfig).validate(rule);
        return readonlyConfig;
    }

    private void assertInvalidUrl(Map<String, Object> config) {
        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class, () -> validateFactoryConfig(config));

        Assertions.assertTrue(error.getMessage().contains("url"), error.getMessage());
    }

    @Test
    public void shouldDeclareStopModeInRuntimeFactoryRule() {
        Option<?> stopMode =
                new PostgresIncrementalSourceFactory()
                        .optionRule().getOptionalOptions().stream()
                                .filter(option -> "stop.mode".equals(option.key()))
                                .findFirst()
                                .orElseThrow(
                                        () -> new AssertionError("Factory must declare stop.mode"));
        Assertions.assertEquals(PostgresSourceOptions.STOP_MODE, stopMode);
        Assertions.assertTrue(stopMode instanceof SingleChoiceOption);
        Assertions.assertEquals(
                Collections.singletonList(StopMode.NEVER),
                ((SingleChoiceOption<?>) stopMode).getOptionValues());
    }

    @Test
    public void shouldKeepNeverAsDefaultStopMode() {
        ReadonlyConfig config = ReadonlyConfig.fromMap(Collections.emptyMap());

        Assertions.assertEquals(StopMode.NEVER, config.get(PostgresSourceOptions.STOP_MODE));
        Assertions.assertDoesNotThrow(() -> ConfigValidator.of(config).validate(stopModeRule()));
    }

    @Test
    public void shouldAcceptExplicitNeverStopMode() {
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(Collections.singletonMap("stop.mode", "never"));

        Assertions.assertDoesNotThrow(() -> ConfigValidator.of(config).validate(stopModeRule()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"specific", "latest", "timestamp"})
    public void shouldRejectUnsupportedBoundedStopMode(String mode) {
        ReadonlyConfig config = ReadonlyConfig.fromMap(Collections.singletonMap("stop.mode", mode));

        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () -> ConfigValidator.of(config).validate(stopModeRule()));
        Assertions.assertTrue(error.getMessage().contains("stop.mode"));
        Assertions.assertTrue(error.getMessage().contains(mode.toUpperCase(Locale.ROOT)));
    }

    private static OptionRule stopModeRule() {
        return OptionRule.builder().optional(PostgresSourceOptions.STOP_MODE).build();
    }

    @Test
    public void testCreateFormatsSchemaQualifiedTableIdentifiers() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.tableList("inventory.orders", "db1.public.customers");

        PostgresSourceConfig sourceConfig = factory.create(0);

        Assertions.assertEquals(
                "inventory.orders,public.customers",
                sourceConfig.getDbzConfiguration().getString("table.include.list"));
    }

    @Test
    public void testCreateRejectsInvalidTableIdentifier() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.tableList("orders");

        IllegalArgumentException exception =
                Assertions.assertThrows(IllegalArgumentException.class, () -> factory.create(0));

        // Pin the wording: this message is user-facing and predates the PG-base extraction.
        Assertions.assertEquals(
                "Invalid table name: orders ,Postgres identifier is of the form schemaName.tableName",
                exception.getMessage());
    }

    @Test
    public void shouldDisableDebeziumSnapshotForCommittedOffsetStartup() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.startupOptions(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));

        Assertions.assertEquals(
                "never", factory.create(0).getDbzConfiguration().getString("snapshot.mode"));
        // "database.include.list" must stay unset: Debezium turns it into a catalog predicate on
        // dataCollectionFilter(), which rejects the catalog-less TableIds used by PostgreSQL.
        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("database.include.list"));
    }

    @Test
    public void shouldRunDebeziumSnapshotOnlyForSnapshotOnlyStartup() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.startupOptions(new StartupConfig(StartupMode.SNAPSHOT_ONLY, null, null, null));

        Assertions.assertEquals(
                "initial_only", factory.create(0).getDbzConfiguration().getString("snapshot.mode"));
    }

    @Test
    public void shouldLeaveSnapshotModeUnsetForInitialStartup() {
        PostgresSourceConfigFactory factory = baseFactory();

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("snapshot.mode"),
                "initial startup must keep the Debezium default snapshot mode");
    }

    @Test
    public void shouldKeepPostgresSpecificDebeziumProperties() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.tableList("inventory.orders");

        PostgresSourceConfig sourceConfig = factory.create(0);

        Assertions.assertEquals(
                "postgres_cdc_source",
                sourceConfig.getDbzConfiguration().getString("database.server.name"));
        Assertions.assertEquals(
                PostgresIncrementalSourceOptions.DECODING_PLUGIN_NAME.defaultValue(),
                sourceConfig.getDbzConfiguration().getString("plugin.name"));
        Assertions.assertEquals(
                PostgresIncrementalSourceOptions.SLOT_NAME.defaultValue(),
                sourceConfig.getDbzConfiguration().getString("slot.name"));
        Assertions.assertEquals("org.postgresql.Driver", sourceConfig.getDriverClassName());
    }

    @Test
    public void shouldLetUserDebeziumPropertiesOverrideDefaults() {
        PostgresSourceConfigFactory factory = baseFactory();
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("slot.name", "custom_slot");
        dbzProperties.setProperty("plugin.name", "decoderbufs");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "custom_slot", factory.create(0).getDbzConfiguration().getString("slot.name"));
        Assertions.assertEquals(
                "decoderbufs", factory.create(0).getDbzConfiguration().getString("plugin.name"));
    }

    /**
     * Pins the RELATION-message schema-evolution wiring: {@code include.schema.changes} must
     * reflect the actual {@code schema-changes.enabled} option instead of being hardcoded, since
     * Debezium PostgreSQL only emits the RELATION messages {@link PostgresIncrementalSource}'s
     * schema-change resolver depends on when this flag is set.
     */
    @Test
    public void shouldEnableSchemaChangesWhenSchemaEvolutionIsEnabled() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.schemaChangeEnabled(true);

        Assertions.assertEquals(
                "true",
                factory.create(0).getDbzConfiguration().getString("include.schema.changes"));
    }

    @Test
    public void shouldDisableSchemaChangesByDefault() {
        PostgresSourceConfigFactory factory = baseFactory();

        Assertions.assertEquals(
                "false",
                factory.create(0).getDbzConfiguration().getString("include.schema.changes"));
    }

    /**
     * SeaTunnel's own {@code schema-changes.enabled} option must stay authoritative even if a raw
     * {@code debezium.*} passthrough property also happens to set {@code include.schema.changes}.
     */
    @Test
    public void shouldKeepSchemaChangesEnabledAuthoritativeOverUserDebeziumProperties() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.schemaChangeEnabled(true);
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("include.schema.changes", "false");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "true",
                factory.create(0).getDbzConfiguration().getString("include.schema.changes"));
    }

    @Test
    public void shouldNotInheritSslModeFromJdbcUrl() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.originUrl("jdbc:postgresql://127.0.0.1:5432/test?sslmode=verify-full");

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("database.sslmode"));
    }

    @Test
    public void shouldLeaveDatabaseSslModeUnsetWhenOptionIsUnset() {
        PostgresSourceConfigFactory factory = baseFactory();

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("database.sslmode"));
    }

    @Test
    public void shouldKeepDebeziumSslModeWhenOptionIsUnset() {
        PostgresSourceConfigFactory factory = baseFactory();
        factory.originUrl("jdbc:postgresql://127.0.0.1:5432/test?sslmode=disable");
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("database.sslmode", "require");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "require", factory.create(0).getDbzConfiguration().getString("database.sslmode"));
    }

    @Test
    public void shouldLetExplicitSslModeOverrideDebeziumSslMode() {
        PostgresSourceConfigFactory factory =
                factoryFromReadonlyConfig(
                        option(PostgresIncrementalSourceOptions.SSL_MODE.key(), "Require"));
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("database.sslmode", "disable");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "require", factory.create(0).getDbzConfiguration().getString("database.sslmode"));
    }

    @Test
    public void shouldRejectInvalidSslMode() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                factoryFromReadonlyConfig(
                                        option(
                                                PostgresIncrementalSourceOptions.SSL_MODE.key(),
                                                "foo")));

        Assertions.assertTrue(exception.getMessage().contains("sslmode"));
        Assertions.assertTrue(exception.getMessage().contains("foo"));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Valid values: disable, require, verify-ca, verify-full."));
    }

    @Test
    public void shouldRejectAllowSslMode() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                factoryFromReadonlyConfig(
                                        option(
                                                PostgresIncrementalSourceOptions.SSL_MODE.key(),
                                                "allow")));

        Assertions.assertTrue(exception.getMessage().contains("sslmode"));
        Assertions.assertTrue(exception.getMessage().contains("allow"));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Valid values: disable, require, verify-ca, verify-full."));
    }

    @Test
    public void shouldRejectPreferSslMode() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                factoryFromReadonlyConfig(
                                        option(
                                                PostgresIncrementalSourceOptions.SSL_MODE.key(),
                                                "prefer")));

        Assertions.assertTrue(exception.getMessage().contains("sslmode"));
        Assertions.assertTrue(exception.getMessage().contains("prefer"));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("Valid values: disable, require, verify-ca, verify-full."));
    }

    @Test
    public void shouldRejectInvalidPublicationAutocreateMode() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                factoryFromReadonlyConfig(
                                        option(
                                                PostgresIncrementalSourceOptions
                                                        .PUBLICATION_AUTOCREATE_MODE
                                                        .key(),
                                                "foo")));

        Assertions.assertTrue(exception.getMessage().contains("publication.autocreate.mode"));
        Assertions.assertTrue(exception.getMessage().contains("foo"));
    }

    @Test
    public void shouldWritePublicationOptionsWhenSet() {
        Map<String, Object> options = new HashMap<>();
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_NAME.key(), "seatunnel_pub");
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE.key(), "disabled");
        PostgresSourceConfigFactory factory = factoryFromReadonlyConfig(options);

        Assertions.assertEquals(
                "seatunnel_pub",
                factory.create(0).getDbzConfiguration().getString("publication.name"));
        Assertions.assertEquals(
                "disabled",
                factory.create(0).getDbzConfiguration().getString("publication.autocreate.mode"));
    }

    @Test
    public void shouldOmitPublicationKeysWhenUnset() {
        PostgresSourceConfigFactory factory = baseFactory();

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("publication.name"));
        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("publication.autocreate.mode"));
    }

    @Test
    public void shouldNotSetHeartbeatIntervalMsByDefault() {
        PostgresSourceConfigFactory factory = baseFactory();

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("heartbeat.interval.ms"));
    }

    @Test
    public void shouldPassThroughDebeziumHeartbeatIntervalMs() {
        PostgresSourceConfigFactory factory = baseFactory();
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("heartbeat.interval.ms", "10000");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "10000",
                factory.create(0).getDbzConfiguration().getString("heartbeat.interval.ms"));
    }

    @Test
    public void shouldKeepPublicationOptionsAuthoritativeOverUserDebeziumProperties() {
        Map<String, Object> options = new HashMap<>();
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_NAME.key(), "seatunnel_pub");
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE.key(), "filtered");
        PostgresSourceConfigFactory factory = factoryFromReadonlyConfig(options);
        Properties dbzProperties = new Properties();
        dbzProperties.setProperty("publication.name", "dbz_pub");
        dbzProperties.setProperty("publication.autocreate.mode", "all_tables");
        factory.debeziumProperties(dbzProperties);

        Assertions.assertEquals(
                "seatunnel_pub",
                factory.create(0).getDbzConfiguration().getString("publication.name"));
        Assertions.assertEquals(
                "filtered",
                factory.create(0).getDbzConfiguration().getString("publication.autocreate.mode"));
    }

    @Test
    public void shouldTreatBlankOptionsAsUnsetInFromReadonlyConfig() {
        Map<String, Object> options = new HashMap<>();
        options.put(PostgresIncrementalSourceOptions.SSL_MODE.key(), "   ");
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_NAME.key(), "  ");
        options.put(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE.key(), "");
        PostgresSourceConfigFactory factory = factoryFromReadonlyConfig(options);

        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("database.sslmode"));
        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("publication.name"));
        Assertions.assertNull(
                factory.create(0).getDbzConfiguration().getString("publication.autocreate.mode"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "disable",
                "require",
                "verify-ca",
                "verify-full",
                "Require",
                " verify-full "
            })
    public void shouldAcceptValidSslModeInFactoryOptionRule(String sslMode) {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.SSL_MODE.key(), sslMode);

        Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));
    }

    @ParameterizedTest
    @ValueSource(strings = {"foo", "allow", "prefer", "", "   "})
    public void shouldRejectInvalidSslModeInFactoryOptionRule(String sslMode) {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.SSL_MODE.key(), sslMode);

        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class, () -> validateFactoryConfig(config));

        Assertions.assertTrue(error.getMessage().contains("sslmode"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage()
                        .contains("Valid values: disable, require, verify-ca, verify-full."),
                error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"disabled", "filtered", "all_tables", "Disabled", " filtered "})
    public void shouldAcceptValidPublicationAutocreateModeInFactoryOptionRule(String mode) {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE.key(), mode);

        Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));
    }

    @ParameterizedTest
    @ValueSource(strings = {"foo", "", "   "})
    public void shouldRejectInvalidPublicationAutocreateModeInFactoryOptionRule(String mode) {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.PUBLICATION_AUTOCREATE_MODE.key(), mode);

        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class, () -> validateFactoryConfig(config));

        Assertions.assertTrue(
                error.getMessage().contains("publication.autocreate.mode"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("Valid values: disabled, filtered, all_tables."),
                error.getMessage());
    }

    @Test
    public void shouldAcceptNonBlankPublicationNameInFactoryOptionRule() {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.PUBLICATION_NAME.key(), "seatunnel_pub");

        Assertions.assertDoesNotThrow(() -> validateFactoryConfig(config));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t"})
    public void shouldRejectBlankPublicationNameInFactoryOptionRule(String publicationName) {
        Map<String, Object> config = validFactoryConfig();
        config.put(PostgresIncrementalSourceOptions.PUBLICATION_NAME.key(), publicationName);

        OptionValidationException error =
                Assertions.assertThrows(
                        OptionValidationException.class, () -> validateFactoryConfig(config));

        Assertions.assertTrue(error.getMessage().contains("publication.name"), error.getMessage());
    }

    private PostgresSourceConfigFactory factoryFromReadonlyConfig(Map<String, Object> extra) {
        Map<String, Object> options = new HashMap<>();
        options.put(JdbcSourceOptions.USERNAME.key(), "user");
        options.put(JdbcSourceOptions.PASSWORD.key(), "pwd");
        options.putAll(extra);
        PostgresSourceConfigFactory factory = new PostgresSourceConfigFactory();
        factory.fromReadonlyConfig(ReadonlyConfig.fromMap(options));
        factory.hostname("127.0.0.1");
        factory.port(5432);
        factory.originUrl("jdbc:postgresql://127.0.0.1:5432/test");
        factory.databaseList("inventory");
        factory.startupOptions(new StartupConfig(StartupMode.INITIAL, null, null, null));
        factory.stopOptions(new StopConfig(StopMode.NEVER, null, null, null));
        return factory;
    }

    private static Map<String, Object> option(String key, String value) {
        Map<String, Object> options = new HashMap<>();
        options.put(key, value);
        return options;
    }

    private PostgresSourceConfigFactory baseFactory() {
        PostgresSourceConfigFactory factory = new PostgresSourceConfigFactory();
        factory.hostname("127.0.0.1");
        factory.port(5432);
        factory.username("user");
        factory.password("pwd");
        factory.originUrl("jdbc:postgresql://127.0.0.1:5432/test");
        factory.databaseList("inventory");
        factory.startupOptions(new StartupConfig(StartupMode.INITIAL, null, null, null));
        factory.stopOptions(new StopConfig(StopMode.NEVER, null, null, null));
        return factory;
    }
}
