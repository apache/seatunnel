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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.Condition;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.configuration.util.RequiredOption;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.factory.ChangeStreamTableSourceState;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.seatunnel.connectors.cdc.base.option.SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE;
import static org.apache.seatunnel.connectors.cdc.base.option.SourceOptions.STARTUP_SPECIFIC_OFFSET_POS;

public class MySqlIncrementalSourceFactoryTest {

    private static final List<String> SPECIFIC_OFFSET_OPTION_KEYS =
            Arrays.asList(
                    STARTUP_SPECIFIC_OFFSET_FILE.key(),
                    STARTUP_SPECIFIC_OFFSET_POS.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS.key());

    private static OptionRule optionRule() {
        return new MySqlIncrementalSourceFactory().optionRule();
    }

    @Test
    public void testOptionRule() {
        Assertions.assertNotNull((new MySqlIncrementalSourceFactory()).optionRule());
    }

    @Test
    public void testSnapshotOnlyAllowsExactlyOnce() {
        RequiredOption.ConditionalRequiredOptions exactlyOnceRule =
                new MySqlIncrementalSourceFactory()
                        .optionRule().getRequiredOptions().stream()
                                .filter(RequiredOption.ConditionalRequiredOptions.class::isInstance)
                                .map(RequiredOption.ConditionalRequiredOptions.class::cast)
                                .filter(
                                        rule ->
                                                rule.getRequiredOption()
                                                        .contains(SourceOptions.EXACTLY_ONCE))
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                new AssertionError(
                                                        "exactly_once conditional rule is missing"));
        Set<Object> startupModes = new HashSet<>();
        Condition<?> condition = exactlyOnceRule.getCondition();
        while (condition != null) {
            Assertions.assertEquals(
                    MySqlIncrementalSourceOptions.STARTUP_MODE, condition.getOption());
            startupModes.add(condition.getExpectValue());
            condition = condition.getNext();
        }

        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(StartupMode.INITIAL, StartupMode.SNAPSHOT_ONLY)),
                startupModes);
    }

    @Test
    public void testFileAndPosOnlySpecificOffsetsRemainValid() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");
        options.put(STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000004");
        options.put(STARTUP_SPECIFIC_OFFSET_POS.key(), 8937L);
        assertValid(options);
    }

    @Test
    public void testOptionalSpecificOffsetMetadataRemainsValid() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");
        options.put(STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000004");
        options.put(STARTUP_SPECIFIC_OFFSET_POS.key(), 8937L);
        options.put(
                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET.key(),
                "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5");
        options.put(MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS.key(), 0L);
        options.put(MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS.key(), 0L);
        assertValid(options);
    }

    @Test
    public void testConfigurationWithoutSpecificOffsetsRemainsValid() {
        assertValid(basicOptions());
    }

    @Test
    public void testExplicitWrongModeRejectsEverySpecificOffset() {
        for (String optionKey : SPECIFIC_OFFSET_OPTION_KEYS) {
            Map<String, Object> options = basicOptions();
            options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "EARLIEST");
            options.put(optionKey, sampleValue(optionKey));
            OptionValidationException error = assertValidationFails(options);
            Assertions.assertTrue(
                    error.getMessage().contains("specific-offset")
                            && error.getMessage().contains("can only be used when"),
                    () ->
                            "explicit wrong mode must reject '"
                                    + optionKey
                                    + "': "
                                    + error.getMessage());
        }
    }

    @Test
    public void testOmittedModeRejectsEverySpecificOffset() {
        for (String optionKey : SPECIFIC_OFFSET_OPTION_KEYS) {
            Map<String, Object> options = basicOptions();
            options.put(optionKey, sampleValue(optionKey));
            OptionValidationException error = assertValidationFails(options);
            Assertions.assertTrue(
                    error.getMessage().contains("specific-offset")
                            && error.getMessage().contains("can only be used when"),
                    () -> "omitted mode must reject '" + optionKey + "': " + error.getMessage());
        }
    }

    @Test
    public void testSpecificModeWithoutAnchorsIsRejected() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");

        OptionValidationException error = assertValidationFails(options);
        Assertions.assertTrue(
                error.getMessage().contains(STARTUP_SPECIFIC_OFFSET_FILE.key())
                        && error.getMessage().contains(STARTUP_SPECIFIC_OFFSET_POS.key())
                        && error.getMessage()
                                .contains(
                                        MySqlIncrementalSourceOptions.STARTUP_MODE.key()
                                                + "' requires"),
                () -> "specific without anchors must be rejected: " + error.getMessage());
    }

    @Test
    public void testPartialAnchorsAreRejected() {
        Map<String, Object> fileOnly = basicOptions();
        fileOnly.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");
        fileOnly.put(STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000004");
        OptionValidationException fileOnlyError = assertValidationFails(fileOnly);
        Assertions.assertTrue(
                fileOnlyError.getMessage().contains(STARTUP_SPECIFIC_OFFSET_POS.key()),
                () -> "file-only must complain about missing pos: " + fileOnlyError.getMessage());

        Map<String, Object> posOnly = basicOptions();
        posOnly.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");
        posOnly.put(STARTUP_SPECIFIC_OFFSET_POS.key(), 8937L);
        OptionValidationException posOnlyError = assertValidationFails(posOnly);
        Assertions.assertTrue(
                posOnlyError.getMessage().contains(STARTUP_SPECIFIC_OFFSET_FILE.key()),
                () -> "pos-only must complain about missing file: " + posOnlyError.getMessage());
    }

    @Test
    public void testBlankSpecificOffsetValuesAreRejected() {
        Map<String, Object> blankGtid = specificOffsets();
        blankGtid.put(MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET.key(), " ");
        OptionValidationException gtidError = assertValidationFails(blankGtid);
        Assertions.assertTrue(
                gtidError
                                .getMessage()
                                .contains(
                                        MySqlIncrementalSourceOptions
                                                .STARTUP_SPECIFIC_OFFSET_GTID_SET
                                                .key())
                        && gtidError.getMessage().contains("must not be blank"),
                () -> "blank gtid-set must be rejected: " + gtidError.getMessage());

        Map<String, Object> blankFile = specificOffsets();
        blankFile.put(STARTUP_SPECIFIC_OFFSET_FILE.key(), "");
        OptionValidationException fileError = assertValidationFails(blankFile);
        Assertions.assertTrue(
                fileError.getMessage().contains(STARTUP_SPECIFIC_OFFSET_FILE.key())
                        && fileError.getMessage().contains("must not be blank"),
                () -> "blank file must be rejected: " + fileError.getMessage());
    }

    @Test
    public void testNegativeSkipValuesAreRejected() {
        for (String optionKey :
                Arrays.asList(
                        MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS.key(),
                        MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS.key())) {
            Map<String, Object> options = specificOffsets();
            options.put(optionKey, -1L);
            OptionValidationException error = assertValidationFails(options);
            Assertions.assertTrue(
                    error.getMessage().contains(optionKey)
                            && error.getMessage().contains("must be greater than or equal to 0"),
                    () -> "negative skip must be rejected: " + error.getMessage());
        }
    }

    @Test
    public void testSnapshotOnlyWithoutStreamingOptionsIsValid() {
        assertValid(snapshotOnlyOptions());

        Map<String, Object> explicitNever = snapshotOnlyOptions();
        explicitNever.put(MySqlIncrementalSourceOptions.STOP_MODE.key(), "never");
        assertValid(explicitNever);
    }

    @Test
    public void testSnapshotOnlyRejectsStopMode() {
        for (String stopMode : Arrays.asList("latest", "specific")) {
            Map<String, Object> options = snapshotOnlyOptions();
            options.put(MySqlIncrementalSourceOptions.STOP_MODE.key(), stopMode);
            if ("specific".equals(stopMode)) {
                options.put(SourceOptions.STOP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000004");
                options.put(SourceOptions.STOP_SPECIFIC_OFFSET_POS.key(), 8937L);
            }
            OptionValidationException error = assertValidationFails(options);
            Assertions.assertTrue(
                    error.getMessage().contains("'stop.mode = " + stopMode + "'"),
                    () ->
                            "snapshot-only must reject stop.mode "
                                    + stopMode
                                    + ": "
                                    + error.getMessage());
        }
    }

    @Test
    public void testSnapshotOnlyRejectsStartupTimestamp() {
        Map<String, Object> options = snapshotOnlyOptions();
        options.put(SourceOptions.STARTUP_TIMESTAMP.key(), 1L);

        OptionValidationException error = assertValidationFails(options);
        Assertions.assertTrue(
                error.getMessage()
                        .contains(
                                "startup offset option '"
                                        + SourceOptions.STARTUP_TIMESTAMP.key()
                                        + "' is not allowed"),
                () -> "snapshot-only must reject startup.timestamp: " + error.getMessage());
    }

    @Test
    public void testSnapshotOnlyRejectsEverySpecificOffset() {
        for (String optionKey : SPECIFIC_OFFSET_OPTION_KEYS) {
            Map<String, Object> options = snapshotOnlyOptions();
            options.put(optionKey, sampleValue(optionKey));
            OptionValidationException error = assertValidationFails(options);
            Assertions.assertTrue(
                    error.getMessage().contains("current mode is 'SNAPSHOT_ONLY'"),
                    () -> "snapshot-only must reject '" + optionKey + "': " + error.getMessage());
        }
    }

    @Test
    public void testTimestampModeStillRequiresStartupTimestamp() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "timestamp");
        assertValidationFails(options);

        options.put(SourceOptions.STARTUP_TIMESTAMP.key(), 1L);
        assertValid(options);
    }

    @Test
    public void testUnknownSchemaChangeIncludeStillRejectedWhenCreatingAndRestoringSource() {
        Map<String, Object> options = basicOptions();
        options.put(SourceOptions.SCHEMA_CHANGES_INCLUDE.key(), Arrays.asList("rename.tabble"));
        MySqlIncrementalSourceFactory factory = new MySqlIncrementalSourceFactory();
        TableSourceFactoryContext context =
                new TableSourceFactoryContext(
                        ReadonlyConfig.fromMap(options), getClass().getClassLoader());
        ChangeStreamTableSourceState<Serializable, SourceSplit> state =
                new ChangeStreamTableSourceState<>(null, Collections.emptyList());

        IllegalArgumentException createError =
                Assertions.assertThrows(
                        IllegalArgumentException.class, () -> factory.createSource(context));
        Assertions.assertTrue(createError.getMessage().contains("schema-changes.include"));
        Assertions.assertTrue(createError.getMessage().contains("rename.tabble"));
        IllegalArgumentException restoreError =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> factory.restoreSource(context, state));
        Assertions.assertEquals(createError.getMessage(), restoreError.getMessage());
    }

    private static Map<String, Object> snapshotOnlyOptions() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "snapshot-only");
        return options;
    }

    private static Map<String, Object> basicOptions() {
        Map<String, Object> options = new HashMap<>();
        options.put(MySqlIncrementalSourceOptions.USERNAME.key(), "root");
        options.put(MySqlIncrementalSourceOptions.PASSWORD.key(), "password");
        options.put(MySqlIncrementalSourceOptions.URL.key(), "jdbc:mysql://localhost:3306");
        options.put(MySqlIncrementalSourceOptions.TABLE_PATTERN.key(), "db\\..*");
        return options;
    }

    private static Map<String, Object> specificOffsets() {
        Map<String, Object> options = basicOptions();
        options.put(MySqlIncrementalSourceOptions.STARTUP_MODE.key(), "SPECIFIC");
        options.put(STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000004");
        options.put(STARTUP_SPECIFIC_OFFSET_POS.key(), 8937L);
        return options;
    }

    private static Object sampleValue(String optionKey) {
        if (MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS
                        .key()
                        .equals(optionKey)
                || MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS
                        .key()
                        .equals(optionKey)) {
            return 0L;
        }
        if (STARTUP_SPECIFIC_OFFSET_POS.key().equals(optionKey)) {
            return 8937L;
        }
        return "mysql-bin.000004";
    }

    private static void assertValid(Map<String, Object> options) {
        ConfigValidator.of(ReadonlyConfig.fromMap(options)).validate(optionRule());
    }

    private static OptionValidationException assertValidationFails(Map<String, Object> options) {
        return Assertions.assertThrows(
                OptionValidationException.class,
                () -> ConfigValidator.of(ReadonlyConfig.fromMap(options)).validate(optionRule()));
    }
}
