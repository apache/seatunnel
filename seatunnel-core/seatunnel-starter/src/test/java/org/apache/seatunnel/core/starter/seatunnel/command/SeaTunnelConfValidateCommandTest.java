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

package org.apache.seatunnel.core.starter.seatunnel.command;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.core.starter.exception.ConfigCheckException;
import org.apache.seatunnel.core.starter.seatunnel.SeaTunnelClient;
import org.apache.seatunnel.core.starter.seatunnel.args.ClientCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.core.starter.utils.FileUtils;
import org.apache.seatunnel.core.starter.validation.ConfigValidationResult;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.github.stefanbirkner.systemlambda.SystemLambda.catchSystemExit;
import static com.github.stefanbirkner.systemlambda.SystemLambda.tapSystemOutNormalized;

public class SeaTunnelConfValidateCommandTest {

    @AfterEach
    void clearTransformRecording() {
        DryRunTestTransformFactory.stopRecording();
    }

    @Test
    public void testValidStaticDryRun() {
        ClientCommandArgs args = buildArgs("config/valid_static_dryrun.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        Assertions.assertDoesNotThrow(command::execute);
    }

    @Test
    public void testValidationResultForValidConfig() {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildArgs("config/valid_static_dryrun.json"));

        ConfigValidationResult result = command.validateResult();

        Assertions.assertTrue(result.isValid());
        Assertions.assertEquals("static", result.getPhase());
        Assertions.assertTrue(result.getErrors().isEmpty());
    }

    @Test
    public void testJsonOutputForSuccessfulValidation() throws Exception {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildJsonArgs("config/valid_static_dryrun.json"));

        String output = tapSystemOutNormalized(command::execute);

        Assertions.assertTrue(output.contains("\"valid\":true"), output);
        Assertions.assertTrue(output.contains("\"phase\":\"static\""), output);
        Assertions.assertTrue(output.contains("\"errors\":[]"), output);
    }

    @Test
    public void testJsonOutputForFailedValidationRetainsFailure() throws Exception {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(
                        buildJsonArgs("config/invalid_dryrun_missing_required.json"));

        String output =
                tapSystemOutNormalized(
                        () -> Assertions.assertEquals(1, command.executeForExitCode()));

        Assertions.assertTrue(output.contains("\"valid\":false"), output);
        Assertions.assertTrue(output.contains("\"phase\":\"static\""), output);
        Assertions.assertTrue(output.contains("\"errors\":[{"), output);
    }

    @Test
    public void testJsonStaticFailureSanitizesResultWithoutThrowing() throws Exception {
        Path configFile = Files.createTempFile("seatunnel-static-sensitive-failure", ".json");
        Files.write(
                configFile,
                ("{\n"
                                + "  \"env\": {\"parallelism\": 1, \"job.mode\": \"BATCH\"},\n"
                                + "  \"source\": [{\"plugin_name\": "
                                + "\"jdbc:mysql://alice:secret-password@db.example.com:3306/orders\", "
                                + "\"plugin_output\": \"fake\"}],\n"
                                + "  \"sink\": [{\"plugin_name\": \"Console\", "
                                + "\"plugin_input\": \"fake\"}]\n"
                                + "}")
                        .getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();

        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildJsonArgsFromPath(configFile.toString()));
        String output =
                tapSystemOutNormalized(
                        () -> Assertions.assertEquals(1, command.executeForExitCode()));

        Assertions.assertFalse(output.contains("secret-password"), output);
        Assertions.assertFalse(
                JsonUtils.readTree(output.getBytes(StandardCharsets.UTF_8))
                        .get("valid")
                        .asBoolean());
        Assertions.assertTrue(
                JsonUtils.readTree(output.getBytes(StandardCharsets.UTF_8))
                        .at("/errors/0/message")
                        .asText()
                        .contains("the configured JDBC URL"),
                output);
    }

    @Test
    public void testDefaultOutputDoesNotEmitJson() throws Exception {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildArgs("config/valid_static_dryrun.json"));

        String output = tapSystemOutNormalized(command::execute);

        Assertions.assertFalse(output.contains("\"schemaVersion\""), output);
    }

    @Test
    public void testJsonLauncherFailureExitsWithoutTextExceptionLogging() throws Exception {
        String[] args = {
            "-c",
            resolveConfigPath("config/invalid_dryrun_missing_required.json"),
            "--check",
            "--format",
            "json"
        };
        String output =
                tapSystemOutNormalized(
                        () ->
                                Assertions.assertEquals(
                                        1, catchSystemExit(() -> SeaTunnelClient.main(args))));
        Assertions.assertEquals(1, output.trim().split("\\R").length, output);
        Assertions.assertFalse(
                JsonUtils.readTree(output.getBytes(StandardCharsets.UTF_8))
                        .get("valid")
                        .asBoolean());
        Assertions.assertFalse(output.contains("Config Error"), output);
    }

    @Test
    public void testJsonProgrammaticValidationDoesNotEmitOutput() throws Exception {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(
                        buildJsonArgs("config/invalid_dryrun_missing_required.json"));
        String output =
                tapSystemOutNormalized(
                        () -> Assertions.assertFalse(command.validateResult().isValid()));
        Assertions.assertEquals("", output);
    }

    @Test
    public void testNullMessageAndPathResolutionPreserveTextContract() throws Exception {
        ClientCommandArgs textArgs = buildArgs("config/valid_static_dryrun.json");
        IllegalArgumentException failure = new IllegalArgumentException();
        try (MockedStatic<FileUtils> files = Mockito.mockStatic(FileUtils.class)) {
            files.when(() -> FileUtils.getConfigPath(textArgs)).thenThrow(failure);
            SeaTunnelConfValidateCommand textCommand = new SeaTunnelConfValidateCommand(textArgs);
            Assertions.assertSame(
                    failure,
                    Assertions.assertThrows(IllegalArgumentException.class, textCommand::execute));
            ConfigValidationResult result = textCommand.validateResult();
            Assertions.assertFalse(result.isValid());
            Assertions.assertEquals("Validation failed", result.getErrors().get(0).getMessage());
        }
    }

    @Test
    public void testStaticTextFailureDoesNotExposeRawCause() {
        ClientCommandArgs args = buildArgs("config/valid_static_dryrun.json");
        Path configPath = FileUtils.getConfigPath(args);
        IllegalArgumentException failure =
                new IllegalArgumentException(
                        "password=fixture-password token=fixture-token",
                        new IllegalStateException("nested credential=fixture-credential"));
        try (MockedStatic<ConfigBuilder> configs = Mockito.mockStatic(ConfigBuilder.class)) {
            configs.when(() -> ConfigBuilder.of(configPath, args.getVariables()))
                    .thenThrow(failure);
            SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

            ConfigCheckException exception =
                    Assertions.assertThrows(ConfigCheckException.class, command::execute);

            Assertions.assertTrue(exception.getMessage().startsWith("Static analysis failed: "));
            Assertions.assertTrue(exception.getMessage().contains("password=***"));
            Assertions.assertTrue(exception.getMessage().contains("token=***"));
            StringWriter stackTrace = new StringWriter();
            exception.printStackTrace(new PrintWriter(stackTrace));
            Assertions.assertFalse(stackTrace.toString().contains("fixture-password"));
            Assertions.assertFalse(stackTrace.toString().contains("fixture-token"));
            Assertions.assertFalse(stackTrace.toString().contains("fixture-credential"));
            Assertions.assertNull(exception.getCause());
        }
    }

    @Test
    public void testStaticTextNullMessageUsesFallback() {
        ClientCommandArgs args = buildArgs("config/valid_static_dryrun.json");
        Path configPath = FileUtils.getConfigPath(args);
        try (MockedStatic<ConfigBuilder> configs = Mockito.mockStatic(ConfigBuilder.class)) {
            configs.when(() -> ConfigBuilder.of(configPath, args.getVariables()))
                    .thenThrow(new IllegalArgumentException());
            SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

            ConfigCheckException exception =
                    Assertions.assertThrows(ConfigCheckException.class, command::execute);

            Assertions.assertEquals(
                    "Static analysis failed: Validation failed", exception.getMessage());
        }
    }

    @Test
    public void testValidationResultClassifiesMissingPluginAsOptionError() throws Exception {
        Path configFile = Files.createTempFile("seatunnel-validation-result", ".conf");
        Files.write(
                configFile,
                ("source { FakeSource { plugin_output = output } }\n" + "sink { InMemory {} }")
                        .getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();

        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildArgsFromPath(configFile.toString()));
        ConfigValidationResult result = command.validateResult();

        Assertions.assertFalse(result.isValid());
        Assertions.assertEquals(1, result.getErrors().size());
        Assertions.assertEquals("option", result.getErrors().get(0).getRuleCategory());
        Assertions.assertTrue(result.toJson().contains("\"schemaVersion\":\"1.0\""));
    }

    @Test
    public void testValidationResultClassifiesParseFailure() {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildArgs("config/invalid_hocon_syntax.conf"));

        ConfigValidationResult result = command.validateResult();

        Assertions.assertFalse(result.isValid());
        Assertions.assertEquals("parse", result.getErrors().get(0).getRuleCategory());
    }

    @Test
    public void testValidationResultClassifiesOptionFailure() {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildArgs("config/invalid_option_type.json"));

        ConfigValidationResult result = command.validateResult();

        Assertions.assertFalse(result.isValid());
        Assertions.assertEquals("option", result.getErrors().get(0).getRuleCategory());
    }

    @Test
    public void testValidationResultIncludesConnectFailureLocationAndPlugin() throws Exception {
        Path configFile = Files.createTempFile("seatunnel-validation-connect-failure", ".conf");
        Files.write(
                configFile,
                ("source { DryRunTestSource { fail_connection = true } }\n"
                                + "sink { InMemory {} }")
                        .getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();

        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildConnectArgsFromPath(configFile.toString()));
        ConfigValidationResult result = command.validateResult();

        Assertions.assertFalse(result.isValid());
        Assertions.assertEquals("connectivity", result.getPhase());
        Assertions.assertEquals(
                "source[0](DryRunTestSource)", result.getErrors().get(0).getLocation());
        Assertions.assertEquals("DryRunTestSource", result.getErrors().get(0).getPlugin());
    }

    @Test
    public void testValidationResultSanitizesConnectFailure() throws Exception {
        Path configFile = Files.createTempFile("seatunnel-validation-sensitive-failure", ".conf");
        Files.write(
                configFile,
                ("source { DryRunTestSource { sensitive_connection_failure = true } }\n"
                                + "sink { InMemory {} }")
                        .getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();

        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(buildConnectArgsFromPath(configFile.toString()));
        String message = command.validateResult().getErrors().get(0).getMessage();

        Assertions.assertFalse(message.contains("secret-password"), message);
        Assertions.assertFalse(message.contains("secret-token"), message);
    }

    @Test
    public void testValidationResultClassifiesPluginLoadFailure() {
        SeaTunnelConfValidateCommand command =
                new SeaTunnelConfValidateCommand(
                        buildArgs("config/invalid_plugin_loadability.json"));

        ConfigValidationResult result = command.validateResult();

        Assertions.assertFalse(result.isValid());
        Assertions.assertEquals("plugin", result.getErrors().get(0).getRuleCategory());
    }

    @Test
    public void testValidConnectDryRun() {
        ClientCommandArgs args = buildConnectArgs("config/valid_static_dryrun.json");
        Assertions.assertInstanceOf(SeaTunnelConfValidateCommand.class, args.buildCommand());

        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);
        Assertions.assertDoesNotThrow(command::execute);
    }

    @Test
    public void testConnectDryRunReportsValidatedSourceAndSkippedSink() {
        // FakeSource implements SupportSourceDryRunValidation -> VALIDATED.
        // InMemory sink does not -> SKIPPED, never silently treated as validated.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidator("config/valid_static_dryrun.json");

        Assertions.assertEquals(2, results.size());
        DryRunConnectValidator.PluginResult sourceResult = results.get(0);
        Assertions.assertEquals(PluginType.SOURCE, sourceResult.getPluginType());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.VALIDATED, sourceResult.getStatus());
        DryRunConnectValidator.PluginResult sinkResult = results.get(1);
        Assertions.assertEquals(PluginType.SINK, sinkResult.getPluginType());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, sinkResult.getStatus());
        Assertions.assertTrue(
                sinkResult.getDetail().contains("does not support connect dry-run validation"),
                "Actual: " + sinkResult.getDetail());
    }

    @Test
    public void testConnectDryRunSkipsPipelineWhenSourceSchemaUnknown() {
        // InMemorySource neither supports dry-run validation nor declares a schema in config,
        // so no placeholder schema may be propagated: source and sink must both be SKIPPED.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidator("config/inmemory_to_inmemory_multi_table.conf");

        Assertions.assertEquals(2, results.size());
        DryRunConnectValidator.PluginResult sourceResult = results.get(0);
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, sourceResult.getStatus());
        DryRunConnectValidator.PluginResult sinkResult = results.get(1);
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, sinkResult.getStatus());
        Assertions.assertTrue(
                sinkResult.getDetail().contains("upstream schema not available"),
                "Actual: " + sinkResult.getDetail());
    }

    @Test
    public void testConnectDryRunValidatesTransformAndPropagatesSchema() {
        // Source schema is trusted, so the transform must be built for real: its produced
        // schema (with the copied column) flows downstream instead of the source schema.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  FakeSource {\n"
                                + "    plugin_output = fake_out\n"
                                + "    schema = { fields { id = int, name = string } }\n"
                                + "  }\n"
                                + "}\n"
                                + "transform {\n"
                                + "  Copy {\n"
                                + "    plugin_input = [fake_out]\n"
                                + "    plugin_output = copied\n"
                                + "    src_field = name\n"
                                + "    dest_field = name_copy\n"
                                + "  }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  InMemory { plugin_input = [copied] }\n"
                                + "}");

        Assertions.assertEquals(3, results.size());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.VALIDATED, results.get(0).getStatus());
        DryRunConnectValidator.PluginResult transformResult = results.get(1);
        Assertions.assertEquals(PluginType.TRANSFORM, transformResult.getPluginType());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.VALIDATED, transformResult.getStatus());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, results.get(2).getStatus());
    }

    @Test
    public void testConnectDryRunTerminalOmittedInputUsesNamedSchema() {
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source { FakeSource { plugin_output=src, schema={ fields { name=string } } } }\n"
                                + "transform {\n"
                                + " Copy { plugin_input=[src], plugin_output=named, src_field=name, dest_field=copied }\n"
                                + " Copy { plugin_output=terminal, src_field=copied, dest_field=copied_again }\n"
                                + "}\n"
                                + "sink { InMemory { plugin_input=[terminal] } }");
        Assertions.assertEquals(4, results.size());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.VALIDATED, results.get(2).getStatus());
    }

    @Test
    public void testConnectDryRunRejectsSingleExplicitSelfCycle() {
        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                runConnectValidatorFromString(
                                        "source { DryRunTestSource { plugin_output=src } }\n"
                                                + "transform { Copy { plugin_input=[self], plugin_output=self, src_field=name, dest_field=copied } }\n"
                                                + "sink { InMemory { plugin_input=[self] } }"));
        Assertions.assertTrue(exception.getMessage().contains("self -> self"));
    }

    @Test
    public void testConnectDryRunOmittedInputPrefersExistingDefault() {
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source { DryRunTestSource {} }\n"
                                + "transform {\n"
                                + " DryRunTestTransform { plugin_output=named, expected_input_count=1, expected_input_table=test_table, produced_table=named_table }\n"
                                + " DryRunTestTransform { plugin_output=terminal, expected_input_count=1, expected_input_table=test_table, produced_table=terminal_table }\n"
                                + "}\n"
                                + "sink { DryRunTestSink { plugin_input=[terminal], expected_table=terminal_table } }");
        Assertions.assertEquals(4, results.size());
        results.forEach(
                result ->
                        Assertions.assertEquals(
                                DryRunConnectValidator.PluginResult.Status.VALIDATED,
                                result.getStatus()));
    }

    @Test
    public void testConnectDryRunDuplicateUnnamedOutputsWaitForOtherInput() {
        DryRunTestTransformFactory.startRecording();
        String defaultId = org.apache.seatunnel.api.table.factory.FactoryUtil.DEFAULT_ID;
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source { DryRunTestSource { plugin_output=src } }\n"
                                + "transform {\n"
                                + " DryRunTestTransform { plugin_input=[src], expected_input_count=1, produced_table=first }\n"
                                + " DryRunTestTransform { plugin_input=[src], expected_input_count=1, produced_table=second }\n"
                                + " DryRunTestTransform { plugin_input=["
                                + defaultId
                                + ",later], plugin_output=joined, expected_input_count=2, produced_table=joined }\n"
                                + " DryRunTestTransform { plugin_input=[src], plugin_output=later, expected_input_count=1, produced_table=later }\n"
                                + "}\n"
                                + "sink { DryRunTestSink { plugin_input=[joined], expected_table=joined } }");
        Assertions.assertEquals(6, results.size());
        results.forEach(
                result ->
                        Assertions.assertEquals(
                                DryRunConnectValidator.PluginResult.Status.VALIDATED,
                                result.getStatus()));
        Assertions.assertEquals(
                Arrays.asList("first", "second", "later", "joined"),
                DryRunTestTransformFactory.getCreatedTables());
    }

    @Test
    public void testConnectDryRunRejectsUnresolvedTransformCycleWithoutRetryingIndefinitely() {
        ConfigCheckException exception =
                Assertions.assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () ->
                                Assertions.assertThrows(
                                        ConfigCheckException.class,
                                        () ->
                                                runConnectValidatorFromString(
                                                        "source {\n"
                                                                + "  FakeSource { plugin_output = src, schema = { fields { name = string } } }\n"
                                                                + "}\n"
                                                                + "transform {\n"
                                                                + "  Copy { plugin_input = [t2], plugin_output = t1, src_field = name, dest_field = name_1 }\n"
                                                                + "  Copy { plugin_input = [t1], plugin_output = t2, src_field = name, dest_field = name_2 }\n"
                                                                + "}\n"
                                                                + "sink { InMemory { plugin_input = [src] } }")));

        Assertions.assertTrue(exception.getMessage().contains("Transform dependency cycle"));
        Assertions.assertTrue(exception.getMessage().contains("t1 -> t2 -> t1"));
    }

    @Test
    public void testConnectDryRunValidatesTransformsDeclaredOutOfDependencyOrder() {
        DryRunTestTransformFactory.startRecording();
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  DryRunTestSource { plugin_output = src }\n"
                                + "}\n"
                                + "transform {\n"
                                + "  DryRunTestTransform { plugin_input = [src,t1,t1], plugin_output = t2, expected_input_count = 2, produced_table = t2_table }\n"
                                + "  DryRunTestTransform { plugin_input = [src], plugin_output = t1, expected_input_count = 1, produced_table = t1_table }\n"
                                + "}\n"
                                + "sink { DryRunTestSink { expected_table = t2_table } }");

        Assertions.assertEquals(4, results.size());
        results.forEach(
                result ->
                        Assertions.assertEquals(
                                DryRunConnectValidator.PluginResult.Status.VALIDATED,
                                result.getStatus()));
        Assertions.assertEquals(
                Arrays.asList("t1_table", "t2_table"),
                DryRunTestTransformFactory.getCreatedTables());
    }

    @Test
    public void testConnectDryRunRejectsPartiallyResolvedTransformInputs() {
        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                runConnectValidatorFromString(
                                        "source { DryRunTestSource { plugin_output = src } }\n"
                                                + "transform { NonExistentTransform { plugin_input = [src,missing], plugin_output = t1 } }\n"
                                                + "sink { InMemory { plugin_input = [src] } }"));

        Assertions.assertTrue(
                exception.getMessage().contains("Unable to resolve transform dependencies"));
        Assertions.assertTrue(exception.getMessage().contains("t1 <- [src, missing]"));
    }

    @Test
    public void testConnectDryRunSchedulesLongReverseDependencyChainOnce() {
        int transformCount = 512;
        List<Config> transforms = new ArrayList<>(transformCount);
        for (int outputIndex = transformCount - 1; outputIndex >= 0; outputIndex--) {
            String inputId = outputIndex == 0 ? "src" : "t" + (outputIndex - 1);
            transforms.add(
                    ConfigFactory.parseString(
                            "{ plugin_name=Copy, plugin_input=["
                                    + inputId
                                    + "], plugin_output=t"
                                    + outputIndex
                                    + " }"));
        }

        List<org.apache.seatunnel.engine.core.parse.TransformDependencyScheduler.ScheduledTransform>
                scheduled =
                        DryRunConnectValidator.scheduleTransforms(
                                transforms, Collections.singleton("src"));

        Assertions.assertEquals(transformCount, scheduled.size());
        for (int evaluationIndex = 0; evaluationIndex < transformCount; evaluationIndex++) {
            Assertions.assertEquals(
                    "t" + evaluationIndex, scheduled.get(evaluationIndex).getOutputId());
        }
    }

    @Test
    public void testConnectDryRunDoesNotFallbackAfterAnotherTransformWasScheduled() {
        List<Config> transforms =
                Arrays.asList(
                        ConfigFactory.parseString(
                                "{ plugin_name=Copy, plugin_input=[src], plugin_output=t1 }"),
                        ConfigFactory.parseString(
                                "{ plugin_name=Copy, plugin_input=[missing], plugin_output=t2 }"));

        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                DryRunConnectValidator.scheduleTransforms(
                                        transforms, Collections.singleton("src")));

        Assertions.assertTrue(
                exception.getMessage().contains("Unable to resolve transform dependencies"));
        Assertions.assertTrue(exception.getMessage().contains("t2 <- [missing]"));
    }

    @Test
    public void testConnectDryRunExplicitEmptyInputUsesResolvedTerminalSchema() {
        DryRunTestTransformFactory.startRecording();
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source { DryRunTestSource { plugin_output = src } }\n"
                                + "transform {\n"
                                + "  DryRunTestTransform { plugin_input = [src], plugin_output = t1, expected_input_count = 1, produced_table = t1_table }\n"
                                + "  DryRunTestTransform { plugin_input = [], plugin_output = t2, expected_input_count = 1, produced_table = t2_table }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  DryRunTestSink { plugin_input = [t1], expected_table = t1_table }\n"
                                + "  DryRunTestSink { plugin_input = [t2], expected_table = t2_table }\n"
                                + "}");

        Assertions.assertEquals(5, results.size());
        results.forEach(
                result ->
                        Assertions.assertEquals(
                                DryRunConnectValidator.PluginResult.Status.VALIDATED,
                                result.getStatus()));
        Assertions.assertEquals(
                Arrays.asList("t1_table", "t2_table"),
                DryRunTestTransformFactory.getCreatedTables());
    }

    @Test
    public void testConnectDryRunSkipsTransformWhenUpstreamSchemaUnknown() {
        // The unknown-schema marker must flow through transforms: neither the transform nor
        // the sink may be validated against a placeholder schema.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  InMemorySource { plugin_output = mem_out }\n"
                                + "}\n"
                                + "transform {\n"
                                + "  Copy {\n"
                                + "    plugin_input = [mem_out]\n"
                                + "    plugin_output = copied\n"
                                + "    src_field = name\n"
                                + "    dest_field = name_copy\n"
                                + "  }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  InMemory { plugin_input = [copied] }\n"
                                + "}");

        Assertions.assertEquals(3, results.size());
        for (DryRunConnectValidator.PluginResult result : results) {
            Assertions.assertEquals(
                    DryRunConnectValidator.PluginResult.Status.SKIPPED,
                    result.getStatus(),
                    "Expected SKIPPED but got: " + result);
        }
        Assertions.assertTrue(
                results.get(1).getDetail().contains("upstream schema not available"),
                "Actual: " + results.get(1).getDetail());
    }

    @Test
    public void testConnectDryRunUsesConfigSchemaForUnsupportedSource() {
        // A source without dry-run support but WITH an explicit config schema must still feed
        // meaningful schemas downstream: the sink is skipped for lack of support, not for lack
        // of schema.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  InMemorySource {\n"
                                + "    plugin_output = mem_out\n"
                                + "    schema = { fields { id = int, name = string } }\n"
                                + "  }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  InMemory { plugin_input = [mem_out] }\n"
                                + "}");

        Assertions.assertEquals(2, results.size());
        Assertions.assertTrue(
                results.get(0).getDetail().contains("schema taken from config"),
                "Actual: " + results.get(0).getDetail());
        Assertions.assertTrue(
                results.get(1).getDetail().contains("does not support connect dry-run validation"),
                "Sink must be skipped for missing support, not missing schema. Actual: "
                        + results.get(1).getDetail());
    }

    @Test
    public void testConnectDryRunDoesNotTrustSchemaBlockWithoutFields() {
        // A schema block without fields/columns resolves to the synthetic single-text-column
        // placeholder table, so it must be treated as unknown instead of trusted: both the
        // source and the sink must be SKIPPED.
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  InMemorySource {\n"
                                + "    plugin_output = mem_out\n"
                                + "    schema = { table = \"placeholder_table\" }\n"
                                + "  }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  InMemory { plugin_input = [mem_out] }\n"
                                + "}");

        Assertions.assertEquals(2, results.size());
        DryRunConnectValidator.PluginResult sourceResult = results.get(0);
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, sourceResult.getStatus());
        Assertions.assertTrue(
                sourceResult.getDetail().contains("declares no schema fields"),
                "Actual: " + sourceResult.getDetail());
        DryRunConnectValidator.PluginResult sinkResult = results.get(1);
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.SKIPPED, sinkResult.getStatus());
        Assertions.assertTrue(
                sinkResult.getDetail().contains("upstream schema not available"),
                "Actual: " + sinkResult.getDetail());
    }

    @Test
    public void testConnectDryRunReportsValidatedSink() {
        List<DryRunConnectValidator.PluginResult> results =
                runConnectValidatorFromString(
                        "source {\n"
                                + "  FakeSource {\n"
                                + "    plugin_output = fake_out\n"
                                + "    schema = { fields { id = int, name = string } }\n"
                                + "  }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  DryRunTestSink { plugin_input = [fake_out] }\n"
                                + "}");

        Assertions.assertEquals(2, results.size());
        DryRunConnectValidator.PluginResult sinkResult = results.get(1);
        Assertions.assertEquals(PluginType.SINK, sinkResult.getPluginType());
        Assertions.assertEquals(
                DryRunConnectValidator.PluginResult.Status.VALIDATED, sinkResult.getStatus());
    }

    @Test
    public void testConnectDryRunSinkValidationFailurePropagatesWithLocation() {
        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                runConnectValidatorFromString(
                                        "source {\n"
                                                + "  FakeSource {\n"
                                                + "    plugin_output = fake_out\n"
                                                + "    schema = { fields { id = int } }\n"
                                                + "  }\n"
                                                + "}\n"
                                                + "sink {\n"
                                                + "  DryRunTestSink {\n"
                                                + "    plugin_input = [fake_out]\n"
                                                + "    fail_validation = true\n"
                                                + "  }\n"
                                                + "}"));

        Assertions.assertTrue(
                exception.getMessage().contains("sink[0](DryRunTestSink)"),
                "Error must carry the plugin location. Actual: " + exception.getMessage());
        Assertions.assertTrue(
                exception.getMessage().contains("simulated sink validation failure"),
                "Actual: " + exception.getMessage());
    }

    @Test
    public void testConnectDryRunFailsWhenSourceInfersNoSchema() {
        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                runConnectValidatorFromString(
                                        "source {\n"
                                                + "  DryRunTestSource { empty_schema = true }\n"
                                                + "}\n"
                                                + "sink {\n"
                                                + "  InMemory {}\n"
                                                + "}"));

        Assertions.assertTrue(
                exception.getMessage().contains("did not infer any source schema"),
                "Actual: " + exception.getMessage());
    }

    @Test
    public void testConnectDryRunSourceConnectionFailurePropagatesWithLocation() {
        ConfigCheckException exception =
                Assertions.assertThrows(
                        ConfigCheckException.class,
                        () ->
                                runConnectValidatorFromString(
                                        "source {\n"
                                                + "  DryRunTestSource { fail_connection = true }\n"
                                                + "}\n"
                                                + "sink {\n"
                                                + "  InMemory {}\n"
                                                + "}"));

        Assertions.assertTrue(
                exception.getMessage().contains("source[0](DryRunTestSource)"),
                "Error must carry the plugin location. Actual: " + exception.getMessage());
        Assertions.assertTrue(
                exception.getMessage().contains("simulated connection failure"),
                "Actual: " + exception.getMessage());
    }

    @Test
    public void testConnectDryRunSourceConnectionFailureSanitizesSensitiveJdbcUrl()
            throws Exception {
        Path configFile =
                Files.createTempFile("seatunnel-sensitive-dryrun-connect-failure", ".conf");
        Files.write(
                configFile,
                ("source {\n"
                                + "  DryRunTestSource { sensitive_connection_failure = true }\n"
                                + "}\n"
                                + "sink {\n"
                                + "  InMemory {}\n"
                                + "}")
                        .getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();

        ClientCommandArgs args = buildConnectArgsFromPath(configFile.toString());
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        String message = exception.getMessage();
        Assertions.assertTrue(
                message.contains("source[0](DryRunTestSource)"),
                "Error must carry the plugin location. Actual: " + message);
        Assertions.assertTrue(
                message.contains("the configured JDBC URL"),
                "Error should keep a useful sanitized JDBC failure hint. Actual: " + message);
        Assertions.assertFalse(message.contains("alice:secret-password@"), "Actual: " + message);
        Assertions.assertFalse(message.contains("secret-password"), "Actual: " + message);
        Assertions.assertFalse(message.contains("secret-token"), "Actual: " + message);
        Assertions.assertFalse(message.contains("token=secret-token"), "Actual: " + message);

        StringWriter stackTrace = new StringWriter();
        exception.printStackTrace(new PrintWriter(stackTrace));
        Assertions.assertFalse(stackTrace.toString().contains("jdbc:"), stackTrace.toString());
        Assertions.assertFalse(
                stackTrace.toString().contains("secret-password"), stackTrace.toString());
        Assertions.assertFalse(
                stackTrace.toString().contains("secret-token"), stackTrace.toString());
    }

    private List<DryRunConnectValidator.PluginResult> runConnectValidator(String configFile) {
        Config config = ConfigBuilder.of(Paths.get(resolveConfigPath(configFile)));
        return runConnectValidator(config);
    }

    private List<DryRunConnectValidator.PluginResult> runConnectValidatorFromString(String hocon) {
        return runConnectValidator(ConfigFactory.parseString(hocon));
    }

    private List<DryRunConnectValidator.PluginResult> runConnectValidator(Config config) {
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        DryRunConnectValidator validator =
                new DryRunConnectValidator(
                        config.getConfigList("source"),
                        config.hasPath("transform")
                                ? config.getConfigList("transform")
                                : Collections.emptyList(),
                        config.getConfigList("sink"),
                        classLoader,
                        classLoader);
        return validator.validate();
    }

    @Test
    public void testCheckFlagRoutesToValidation() {
        ClientCommandArgs args = buildCheckArgs("config/valid_static_dryrun.json");
        Assertions.assertInstanceOf(SeaTunnelConfValidateCommand.class, args.buildCommand());

        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);
        Assertions.assertDoesNotThrow(command::execute);
    }

    @Test
    public void testEnvUnknownKeyFailsValidation() {
        ClientCommandArgs args = buildArgs("config/invalid_env_unknown_key.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Connector 'env' has unknown option keys"));
    }

    @Test
    public void testInvalidHoconSyntax() {
        ClientCommandArgs args = buildArgs("config/invalid_hocon_syntax.conf");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Static analysis failed"),
                "Actual: " + exception.getMessage());
    }

    @Test
    public void testInvalidYamlSyntax() {
        ClientCommandArgs args = buildArgs("config/invalid_yaml_syntax.yaml");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Static analysis failed"),
                "Actual: " + exception.getMessage());
    }

    @Test
    public void testUnknownKeyFailsValidation() {
        ClientCommandArgs args = buildArgs("config/invalid_dryrun_unknown_key.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("typo_unknown_key"),
                "Should detect unknown key. Actual: " + exception.getMessage());
    }

    @Test
    public void testMissingRequiredKeyFailsValidation() {
        ClientCommandArgs args = buildArgs("config/invalid_dryrun_missing_required.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Option validation failed"),
                "Should detect missing required option. Actual: " + exception.getMessage());
    }

    @Test
    public void testInvalidOptionType() {
        ClientCommandArgs args = buildArgs("config/invalid_option_type.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Json parsing exception"),
                "Should detect type mismatch. Actual: " + exception.getMessage());
    }

    @Test
    public void testInvalidPluginLoadability() {
        ClientCommandArgs args = buildArgs("config/invalid_plugin_loadability.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("NonExistentConnector"),
                "Should mention the unloadable plugin. Actual: " + exception.getMessage());
    }

    @Test
    public void testInvalidDagTopology() {
        ClientCommandArgs args = buildArgs("config/invalid_dag_topology.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("Miss <Sink> config"),
                "Should detect invalid DAG. Actual: " + exception.getMessage());
    }

    @Test
    public void testInvalidSqlTransform() {
        ClientCommandArgs args = buildArgs("config/invalid_sql_transform.json");
        SeaTunnelConfValidateCommand command = new SeaTunnelConfValidateCommand(args);

        ConfigCheckException exception =
                Assertions.assertThrows(ConfigCheckException.class, command::execute);
        Assertions.assertTrue(
                exception.getMessage().contains("SQL Syntax Error in Sql Transform"),
                "Should detect SQL syntax error. Actual: " + exception.getMessage());
    }

    private ClientCommandArgs buildArgs(String configFile) {
        return buildArgsFromPath(resolveConfigPath(configFile));
    }

    private ClientCommandArgs buildArgsFromPath(String configPath) {
        String[] args = {"-c", configPath, "--dry-run", "static"};
        return CommandLineUtils.parse(args, new ClientCommandArgs(), "seatunnel.sh", true);
    }

    private ClientCommandArgs buildJsonArgs(String configFile) {
        String[] args = {
            "-c", resolveConfigPath(configFile), "--dry-run", "static", "--format", "json"
        };
        return CommandLineUtils.parse(args, new ClientCommandArgs(), "seatunnel.sh", true);
    }

    private ClientCommandArgs buildJsonArgsFromPath(String configPath) {
        String[] args = {"-c", configPath, "--dry-run", "static", "--format", "json"};
        return CommandLineUtils.parse(args, new ClientCommandArgs(), "seatunnel.sh", true);
    }

    private ClientCommandArgs buildConnectArgs(String configFile) {
        return buildConnectArgsFromPath(resolveConfigPath(configFile));
    }

    private ClientCommandArgs buildConnectArgsFromPath(String configPath) {
        String[] args = {"-c", configPath, "--dry-run", "connect"};
        return CommandLineUtils.parse(args, new ClientCommandArgs(), "seatunnel.sh", true);
    }

    private ClientCommandArgs buildCheckArgs(String configFile) {
        String[] args = {"-c", resolveConfigPath(configFile), "--check"};
        return CommandLineUtils.parse(args, new ClientCommandArgs(), "seatunnel.sh", true);
    }

    private String resolveConfigPath(String configFile) {
        try {
            return Paths.get(
                            SeaTunnelConfValidateCommandTest.class
                                    .getResource("/" + configFile)
                                    .toURI())
                    .toString();
        } catch (URISyntaxException e) {
            throw new RuntimeException(e);
        }
    }
}
