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

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.common.constants.ApplicationOperation;
import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.SeaTunnelApplication;
import org.apache.seatunnel.core.starter.seatunnel.args.ApplicationCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.deployment.ApplicationClusterDeployer;
import org.apache.seatunnel.engine.client.deployment.ApplicationClusterDescriptorFactory;
import org.apache.seatunnel.engine.client.deployment.ClusterClientServiceLoader;
import org.apache.seatunnel.engine.client.deployment.ClusterDescriptor;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;
import org.apache.seatunnel.engine.common.runtime.DeployType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.ParameterException;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

import static com.github.stefanbirkner.systemlambda.SystemLambda.catchSystemExit;
import static com.github.stefanbirkner.systemlambda.SystemLambda.tapSystemOut;
import static org.apache.seatunnel.core.starter.constants.SeaTunnelStarterConstants.USAGE_EXIT_CODE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ApplicationExecuteCommandTest {
    @TempDir Path temporary;

    @Test
    void parsesCommandsWithShortLongAndEqualsOptions() throws Exception {
        Path application = temporary.resolve("application.config");
        Files.write(application, "application.worker-count = 2".getBytes(StandardCharsets.UTF_8));
        Path job = temporary.resolve("job config.conf");
        Files.write(job, "env.parallelism = 1".getBytes(StandardCharsets.UTF_8));
        for (String[] arguments :
                new String[][] {
                    {
                        "submit",
                        "-t",
                        "kubernetes",
                        "-c",
                        job.toString(),
                        "-a",
                        application.toString()
                    },
                    {
                        "submit",
                        "--target=KUBERNETES",
                        "--config=" + job,
                        "--application-config=" + application
                    }
                }) {
            ApplicationCommandArgs args = parse(arguments);
            args.buildCommand();
            assertEquals(ApplicationOperation.SUBMIT, args.getOperation());
            assertEquals(DeployType.KUBERNETES, args.getTarget());
            assertEquals(application.toString(), args.getApplicationConfig());
            assertEquals(job.toString(), args.getConfig());
        }
        ApplicationCommandArgs status =
                parse("status", "-t=kubernetes", "--id", "example", "-Dkubernetes.namespace=test");
        status.buildCommand();
        assertEquals("test", status.getOptions().get("kubernetes.namespace"));
        assertEquals(DeployType.KUBERNETES, status.getTarget());
        assertEquals(
                "a=b", parse("status", "-t", "kubernetes", "-Dkey=a=b").getOptions().get("key"));
    }

    @Test
    void repeatedConfigSubmitsOneApplicationAndPrintsEachNativeId() throws Exception {
        Path first =
                Files.writeString(temporary.resolve("first, job.conf"), "env { parallelism = 1 }");
        Path second =
                Files.writeString(temporary.resolve("second.conf"), "env { parallelism = 2 }");
        ApplicationCommandArgs args =
                parse(
                        "submit",
                        "-t",
                        "kubernetes",
                        "-c",
                        first.toString(),
                        "--job-id",
                        "101",
                        "--restore-job-id=11",
                        "--config=" + second,
                        "--job-id=102",
                        "--wait");
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(descriptor.deployApplication(any())).thenReturn("new-app");
        when(factory.parseApplicationId("new-app")).thenReturn("new-app");
        when(descriptor.getApplicationStatus("new-app")).thenReturn(ApplicationStatus.SUCCEEDED);
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            String output = tapSystemOut(() -> args.buildCommand().execute());
            ArgumentCaptor<ApplicationSpecification> spec =
                    ArgumentCaptor.forClass(ApplicationSpecification.class);
            verify(descriptor).deployApplication(spec.capture());
            verify(descriptor).getApplicationStatus("new-app");
            assertEquals(101L, spec.getValue().getJobs().get(0).getJobId());
            assertEquals(Long.valueOf(11), spec.getValue().getJobs().get(0).getRestoreJobId());
            assertEquals(102L, spec.getValue().getJobs().get(1).getJobId());
            assertNull(spec.getValue().getJobs().get(1).getRestoreJobId());
            assertEquals(2, spec.getValue().getJobs().size());
            assertTrue(output.contains("Application ID: new-app"));
            List<Path> files = List.of(first, second);
            for (int i = 0; i < files.size(); i++) {
                JobSpecification job = spec.getValue().getJobs().get(i);
                Path file = files.get(i);
                assertEquals(Files.readString(file), job.getJobConfig());
                assertTrue(output.contains("Job ID: " + job.getJobId() + " (" + file + ")"));
            }
        }
    }

    @Test
    void singleJobFlagsCanPrecedeConfigAndWholeApplicationRestoreNeedsNoOldFiles()
            throws Exception {
        String path =
                Files.writeString(temporary.resolve("extra.conf"), "env { parallelism = 1 }")
                        .toString();
        ApplicationCommandArgs single =
                parse(
                        "submit",
                        "-t",
                        "kubernetes",
                        "--job-id=70",
                        "--restore-job-id",
                        "60",
                        "-c",
                        path);
        single.buildCommand();
        assertEquals(Long.valueOf(70), single.getJobId());
        assertEquals(Long.valueOf(60), single.getRestoreJobId());
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(descriptor.deployApplication(any())).thenReturn("new-app");
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            parse("submit", "-t", "kubernetes", "--restore-application-id", "old")
                    .buildCommand()
                    .execute();
            parse(
                            "submit",
                            "-t",
                            "kubernetes",
                            "--restore-application-id",
                            "old",
                            "--add-config",
                            path,
                            "--job-id=71",
                            "--add-config",
                            path)
                    .buildCommand()
                    .execute();
            ArgumentCaptor<ApplicationSpecification> spec =
                    ArgumentCaptor.forClass(ApplicationSpecification.class);
            verify(descriptor, times(2)).deployApplication(spec.capture());
            assertTrue(spec.getAllValues().get(0).getJobs().isEmpty());
            assertEquals("old", spec.getValue().getRestoreApplicationId());
            assertEquals(2, spec.getValue().getJobs().size());
            assertEquals(71L, spec.getValue().getJobs().get(0).getJobId());
        }
    }

    @Test
    void stopOnlyConnectsToRunningJobsWhenSavepointsAreRequested() throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        SeaTunnelClient client = mock(SeaTunnelClient.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(factory.parseApplicationId("app")).thenReturn("app");
        when(descriptor.retrieve("app")).thenReturn(() -> client);
        JobClient jobClient = mock(JobClient.class);
        when(client.getJobClient()).thenReturn(jobClient);
        when(jobClient.listJobStatus(false))
                .thenReturn(
                        "[{\"jobId\":11,\"jobStatus\":\"RUNNING\"},{\"jobId\":12,\"jobStatus\":\"FINISHED\"},"
                                + "{\"jobId\":13,\"jobStatus\":\"RUNNING\"}]");
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            parse("stop", "-t", "kubernetes", "--id", "app").buildCommand().execute();
            verify(descriptor).cancelApplication("app");
            verify(descriptor, never()).retrieve(any());
            parse("stop", "-t", "kubernetes", "--id", "app", "--savepoint")
                    .buildCommand()
                    .execute();
            verify(jobClient).savePointJob(11L);
            verify(jobClient, never()).savePointJob(12L);
            verify(jobClient).savePointJob(13L);
            verify(client).close();
            verify(descriptor).cancelApplication("app");
        }
        assertThrows(
                ParameterException.class,
                () ->
                        parse("cancel", "-t", "kubernetes", "--id", "app", "--savepoint")
                                .buildCommand());
    }

    @Test
    void rejectsInvalidMultiJobFlagCombinations() throws Exception {
        String path = Files.createFile(temporary.resolve("job.conf")).toString();
        for (String option : Arrays.asList("--job-id", "--restore-job-id")) {
            assertThrows(
                    ParameterException.class,
                    () ->
                            parse("submit", "-t", "kubernetes", option, "1", "-c", path, "-c", path)
                                    .buildCommand());
        }
        assertThrows(
                ParameterException.class,
                () ->
                        parse("submit", "-t", "kubernetes", "-c", path, "-c", path + ".missing")
                                .buildCommand());
        assertThrows(
                ParameterException.class,
                () ->
                        parse(
                                        "submit",
                                        "-t",
                                        "kubernetes",
                                        "-c",
                                        path,
                                        "--restore-application-id",
                                        "old")
                                .buildCommand());
        assertThrows(
                ParameterException.class,
                () ->
                        parse(
                                        "status",
                                        "-t",
                                        "kubernetes",
                                        "--id",
                                        "a",
                                        "--restore-application-id",
                                        "old")
                                .buildCommand());
    }

    @Test
    void rejectsMissingCommandsTargetsAndRemovedOptionsButAllowsHelp() {
        assertThrows(ParameterException.class, () -> parse("--target", "kubernetes"));
        assertThrows(ParameterException.class, () -> parse("status", "--id", "app"));
        assertThrows(ParameterException.class, () -> parse("submit", "status", "-t", "kubernetes"));
        for (String option :
                new String[] {
                    "-p",
                    "--operation",
                    "-d",
                    "--deploy-type",
                    "-dc",
                    "--deployment-config",
                    "--restore-from-checkpoint",
                    "-ikey=value"
                }) {
            assertThrows(
                    ParameterException.class,
                    () -> parse("submit", "-t", "kubernetes", option, "value"));
        }
        assertTrue(parse("--help").isHelp());
        assertTrue(parse("submit", "--help").isHelp());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void submitsApplicationConfigAndOverridesBeforeResolving(boolean wait) throws Exception {
        Path application = temporary.resolve("application.config");
        Files.write(
                application,
                ("application { name = demo, worker-count = 2 }\n"
                                + "application.worker.slots = ${application.worker-count}\n"
                                + "platform.queue = ${queue}\n")
                        .getBytes(StandardCharsets.UTF_8));
        Path job = temporary.resolve("job.config");
        Files.write(job, "env.parallelism = 1".getBytes(StandardCharsets.UTF_8));
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(descriptor.deployApplication(any())).thenReturn("application_1");
        when(factory.parseApplicationId("application_1")).thenReturn("native-id");
        when(descriptor.getApplicationStatus("native-id")).thenReturn(ApplicationStatus.SUCCEEDED);
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            ApplicationCommandArgs args =
                    parse(
                            "submit",
                            "-t",
                            "kubernetes",
                            "-c",
                            job.toString(),
                            "-a",
                            application.toString(),
                            "-Dapplication.worker-count=3",
                            "-Dqueue=analytics",
                            "--job-id",
                            "30",
                            "--restore-job-id",
                            "8");
            args.setWait(wait);
            args.buildCommand().execute();
        }
        ArgumentCaptor<ApplicationSpecification> specification =
                ArgumentCaptor.forClass(ApplicationSpecification.class);
        verify(descriptor).deployApplication(specification.capture());
        assertEquals("demo", specification.getValue().getName());
        assertEquals(3, specification.getValue().getWorkerCount());
        assertEquals(3, specification.getValue().getWorkerSpecification().getSlots());
        assertEquals(30L, specification.getValue().getJobId());
        assertEquals(Long.valueOf(8), specification.getValue().getRestoreJobId());
        ArgumentCaptor<Map<String, String>> deploymentOptions = ArgumentCaptor.forClass(Map.class);
        int statusQueries = 0;
        if (wait) {
            statusQueries = 1;
        }
        verify(factory, times(1 + statusQueries)).create(deploymentOptions.capture());
        assertEquals("analytics", deploymentOptions.getValue().get("platform.queue"));
        assertEquals(
                1,
                ConfigFactory.parseString(specification.getValue().getJobConfig())
                        .getInt("env.parallelism"));
        verify(descriptor, times(statusQueries)).getApplicationStatus("native-id");
        verify(descriptor, times(1 + statusQueries)).close();
        verify(descriptor, never()).retrieve(any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"job-id", "restore-job-id", "restore-application-id"})
    void rejectsJobIdentityInDeploymentFilesAndOverrides(String key) throws Exception {
        Path deployment =
                Files.writeString(
                        temporary.resolve("application.conf"), "application { " + key + " = 21 }");
        Path job = Files.writeString(temporary.resolve("job.conf"), "env {}");
        for (ApplicationCommandArgs args :
                List.of(
                        parse(
                                "submit",
                                "-t",
                                "kubernetes",
                                "-c",
                                job.toString(),
                                "-a",
                                deployment.toString()),
                        parse(
                                "submit",
                                "-t",
                                "kubernetes",
                                "-c",
                                job.toString(),
                                "-Dapplication." + key + "=21"))) {
            CommandExecuteException failure =
                    assertThrows(
                            CommandExecuteException.class, () -> args.buildCommand().execute());
            assertTrue(failure.getCause().getMessage().contains("--" + key));
        }
    }

    @Test
    void requiresJobFilesExceptForExplicitApplicationRecovery() throws Exception {
        Path job = Files.writeString(temporary.resolve("job.conf"), "env {}");
        assertThrows(
                ParameterException.class,
                () -> parse("submit", "-t", "kubernetes", "--job-id", "1").buildCommand());
        assertThrows(
                ParameterException.class,
                () ->
                        parse("submit", "-t", "kubernetes", "--add-config", job.toString())
                                .buildCommand());
        assertThrows(
                ParameterException.class,
                () ->
                        parse("submit", "-t", "kubernetes", "-Dkubernetes.job-config-file=job.conf")
                                .buildCommand());
    }

    @Test
    void rejectsMissingOrMalformedFilesBeforeOpeningPlatformConnections() throws Exception {
        Path application = temporary.resolve("application.config");
        ApplicationCommandArgs missing =
                parse("status", "-t", "kubernetes", "--id", "app", "-a", application.toString());
        assertTrue(
                assertThrows(ParameterException.class, missing::buildCommand)
                        .getMessage()
                        .contains("--application-config"));
        Files.write(application, "application { invalid".getBytes(StandardCharsets.UTF_8));
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(ClusterClientServiceLoader.class)) {
            assertThrows(CommandExecuteException.class, () -> missing.buildCommand().execute());
            assertTrue(loaders.constructed().isEmpty());
        }
    }

    @Test
    void serviceLoaderRejectsMissingOrAmbiguousProvidersWithoutOpeningConnections()
            throws Exception {
        ApplicationClusterDescriptorFactory<?> provider =
                mock(ApplicationClusterDescriptorFactory.class);
        ApplicationClusterDescriptorFactory<?> duplicate =
                mock(ApplicationClusterDescriptorFactory.class);
        when(provider.getDeployType()).thenReturn(DeployType.KUBERNETES);
        when(duplicate.getDeployType()).thenReturn(DeployType.KUBERNETES);
        ServiceLoader<ApplicationClusterDescriptorFactory> providers = mock(ServiceLoader.class);
        when(providers.iterator())
                .thenAnswer(ignored -> Collections.singletonList(provider).iterator());
        try (MockedStatic<ServiceLoader> spi = mockStatic(ServiceLoader.class)) {
            spi.when(() -> ServiceLoader.load(ApplicationClusterDescriptorFactory.class))
                    .thenReturn(providers);
            ClusterClientServiceLoader loader = new ClusterClientServiceLoader();
            assertSame(provider, loader.getClusterClientFactory(DeployType.KUBERNETES));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> loader.getClusterClientFactory(DeployType.STANDALONE));
            when(providers.iterator())
                    .thenAnswer(ignored -> Arrays.asList(provider, duplicate).iterator());
            assertThrows(
                    IllegalStateException.class,
                    () -> loader.getClusterClientFactory(DeployType.KUBERNETES));
            verify(provider, never()).create(any());
            verify(duplicate, never()).create(any());
        }
    }

    @Test
    void deployerUsesInjectedLoaderAndClosesDescriptorOnSuccessAndFailure() throws Exception {
        ClusterClientServiceLoader loader = mock(ClusterClientServiceLoader.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationSpecification specification = mock(ApplicationSpecification.class);
        when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES)).thenReturn(factory);
        when(factory.create(Collections.emptyMap())).thenReturn(descriptor);
        when(descriptor.deployApplication(specification)).thenReturn("application_1");
        ApplicationClusterDeployer deployer =
                new ApplicationClusterDeployer(
                        loader, DeployType.KUBERNETES, specification, Collections.emptyMap());
        assertEquals("application_1", deployer.<String>run());
        verify(descriptor).close();

        Exception failure = new Exception("submission rejected");
        Exception closeFailure = new Exception("close failed");
        when(descriptor.deployApplication(specification)).thenThrow(failure);
        doThrow(closeFailure).when(descriptor).close();
        assertSame(failure, assertThrows(Exception.class, deployer::run));
        assertSame(closeFailure, failure.getSuppressed()[0]);
        verify(descriptor, times(2)).close();
        verify(descriptor, never()).cancelApplication(any());
        verify(descriptor, never()).retrieve(any());
    }

    @Test
    void reportsApplicationStateWithoutConnectingToMaster() throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        when(descriptor.getApplicationStatus("app")).thenReturn(ApplicationStatus.UNKNOWN);
        ApplicationCommandArgs args = new ApplicationCommandArgs();
        ApplicationExecuteCommand command = new ApplicationExecuteCommand(args);
        assertEquals(ApplicationStatus.UNKNOWN, command.getStatus(descriptor, "app"));
        args.setWait(true);
        assertEquals(ApplicationStatus.UNKNOWN, command.getStatus(descriptor, "app"));
        verify(descriptor, never()).retrieve(any());
    }

    @Test
    void statusWithoutWaitReportsUnknownWithoutFailing() throws Exception {
        assertEquals(0, executeStatus(ApplicationStatus.UNKNOWN, false));
    }

    @Test
    void statusWithWaitReportsUnknownWithDistinctExitCode() throws Exception {
        assertEquals(
                ApplicationExecuteCommand.UNKNOWN_STATUS_EXIT_CODE,
                executeStatus(ApplicationStatus.UNKNOWN, true));
    }

    @Test
    void statusWithWaitReportsCanceledWithoutFailing() throws Exception {
        assertEquals(0, executeStatus(ApplicationStatus.CANCELED, true));
    }

    @Test
    void statusWithoutWaitReportsFailedWithoutFailing() throws Exception {
        assertEquals(0, executeStatus(ApplicationStatus.FAILED, false));
    }

    @Test
    void statusWithWaitFailsOnFailed() {
        assertThrows(
                CommandExecuteException.class, () -> executeStatus(ApplicationStatus.FAILED, true));
    }

    @ParameterizedTest
    @ValueSource(strings = {"status", "submit"})
    void unknownWaitExitsTwoFromApplicationEntrypoint(String operation) throws Exception {
        Path application = temporary.resolve("application.config");
        Files.write(application, "application.name = demo".getBytes(StandardCharsets.UTF_8));
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(factory.parseApplicationId("application_1")).thenReturn("native-id");
        when(descriptor.deployApplication(any())).thenReturn("application_1");
        when(descriptor.getApplicationStatus("native-id")).thenReturn(ApplicationStatus.UNKNOWN);
        String[] arguments;
        int connections = 1;
        if ("submit".equals(operation)) {
            Path job = Files.writeString(temporary.resolve("job.conf"), "env {}");
            arguments =
                    new String[] {
                        "submit",
                        "-t",
                        "kubernetes",
                        "-a",
                        application.toString(),
                        "-c",
                        job.toString(),
                        "--wait"
                    };
            connections = 2;
        } else {
            arguments =
                    new String[] {"status", "-t", "kubernetes", "--id", "application_1", "--wait"};
        }
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            assertEquals(2, catchSystemExit(() -> SeaTunnelApplication.main(arguments)));
        }
        verify(descriptor).getApplicationStatus("native-id");
        verify(descriptor, times(connections)).close();
        verify(descriptor, never()).cancelApplication(any());
    }

    @Test
    void helpExitsZeroBeforeCommandValidation() throws Exception {
        int statusCode =
                catchSystemExit(
                        () ->
                                SeaTunnelApplication.main(
                                        new String[] {"status", "-t", "kubernetes", "--help"}));
        assertEquals(0, statusCode);
    }

    @Test
    void submitWithMissingApplicationConfigExitsThroughUsagePath() throws Exception {
        int statusCode =
                catchSystemExit(
                        () ->
                                CommandLineUtils.parse(
                                        new String[] {
                                            "submit",
                                            "-t",
                                            "kubernetes",
                                            "-a",
                                            temporary.resolve("missing.config").toString()
                                        },
                                        new ApplicationCommandArgs(),
                                        "seatunnel-application.sh",
                                        false,
                                        ApplicationCommandArgs::validateCommandOptions,
                                        0));
        assertEquals(USAGE_EXIT_CODE, statusCode);
    }

    private int executeStatus(ApplicationStatus status, boolean wait) throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.parseApplicationId("application_1")).thenReturn("native-id");
        doReturn(descriptor).when(factory).create(any());
        when(descriptor.getApplicationStatus("native-id")).thenReturn(status);
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            ApplicationCommandArgs args =
                    parse("status", "-t", "kubernetes", "--id", "application_1");
            args.setWait(wait);
            ApplicationExecuteCommand command = (ApplicationExecuteCommand) args.buildCommand();
            command.execute();
            verify(descriptor).close();
            return command.getExitCode();
        }
    }

    @Test
    void waitsForPlatformTerminalState() throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        when(descriptor.getApplicationStatus("app"))
                .thenReturn(ApplicationStatus.RUNNING, ApplicationStatus.SUCCEEDED);
        ApplicationCommandArgs args = new ApplicationCommandArgs();
        args.setWait(true);
        assertEquals(
                ApplicationStatus.SUCCEEDED,
                new ApplicationExecuteCommand(args).getStatus(descriptor, "app"));
        verify(descriptor, times(2)).getApplicationStatus("app");
        verify(descriptor, never()).retrieve(any());
    }

    @Test
    void failsWithTheLastStatusWhenTheWaitTimeoutElapses() throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        when(descriptor.getApplicationStatus("app")).thenReturn(ApplicationStatus.RUNNING);
        ApplicationCommandArgs args = new ApplicationCommandArgs();
        args.setWait(true);
        args.setWaitTimeoutMillis(50L);
        args.setWaitIntervalMillis(50L);
        ApplicationExecuteCommand command = new ApplicationExecuteCommand(args);
        CommandExecuteException failure =
                assertThrows(
                        CommandExecuteException.class, () -> command.getStatus(descriptor, "app"));
        assertTrue(failure.getMessage().contains("Timed out after 50 ms"));
        assertTrue(failure.getMessage().contains("last status: RUNNING"));
    }

    @Test
    void waitFlagsRequireWaitAndPositiveValues() {
        ApplicationCommandArgs status = new ApplicationCommandArgs();
        status.setOperation(ApplicationOperation.STATUS);
        status.setTarget(DeployType.KUBERNETES);
        status.setId("application_1");
        status.setWait(true);
        status.setWaitTimeoutMillis(100L);
        status.setWaitIntervalMillis(200L);
        assertTrue(status.buildCommand() instanceof ApplicationExecuteCommand);
        assertEquals(100L, status.resolvedWaitTimeoutMillis());
        assertEquals(200L, status.resolvedWaitIntervalMillis());

        ApplicationCommandArgs defaults = new ApplicationCommandArgs();
        defaults.setOperation(ApplicationOperation.STATUS);
        defaults.setTarget(DeployType.KUBERNETES);
        defaults.setId("application_1");
        defaults.setWait(true);
        assertEquals(0L, defaults.resolvedWaitTimeoutMillis());
        assertEquals(
                ApplicationCommandArgs.DEFAULT_WAIT_INTERVAL_MILLIS,
                defaults.resolvedWaitIntervalMillis());

        status.setWaitIntervalMillis(0L);
        assertThrows(ParameterException.class, status::buildCommand);
        status.setWaitIntervalMillis(200L);
        status.setWait(false);
        assertThrows(ParameterException.class, status::buildCommand);
    }

    @Test
    void statusAndCancelUseApplicationIdWithoutJobId() throws Exception {
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.parseApplicationId("application_1")).thenReturn("native-id");
        doReturn(descriptor).when(factory).create(any());
        when(descriptor.getApplicationStatus("native-id")).thenReturn(ApplicationStatus.SUCCEEDED);
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            for (ApplicationOperation operation :
                    new ApplicationOperation[] {
                        ApplicationOperation.STATUS, ApplicationOperation.CANCEL
                    }) {
                ApplicationCommandArgs args =
                        parse(
                                operation.getOperation(),
                                "-t",
                                "kubernetes",
                                "--id",
                                "application_1");
                args.setWait(operation == ApplicationOperation.STATUS);
                args.buildCommand().execute();
            }
        }
        verify(descriptor).getApplicationStatus("native-id");
        verify(descriptor).cancelApplication("native-id");
        verify(descriptor, never()).retrieve(any());
        verify(descriptor, times(2)).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void submitsWithDeploymentOverridesOnly(boolean wait) throws Exception {
        Path job = Files.writeString(temporary.resolve("job.conf"), "env {}");
        ClusterDescriptor<String> descriptor = mock(ClusterDescriptor.class);
        ApplicationClusterDescriptorFactory<String> factory =
                mock(ApplicationClusterDescriptorFactory.class);
        when(factory.create(any())).thenReturn(descriptor);
        when(descriptor.deployApplication(any())).thenReturn("application_1");
        when(factory.parseApplicationId("application_1")).thenReturn("native-id");
        when(descriptor.getApplicationStatus("native-id")).thenReturn(ApplicationStatus.SUCCEEDED);
        try (MockedConstruction<ClusterClientServiceLoader> loaders =
                mockConstruction(
                        ClusterClientServiceLoader.class,
                        (loader, context) ->
                                when(loader.<String>getClusterClientFactory(DeployType.KUBERNETES))
                                        .thenReturn(factory))) {
            ApplicationCommandArgs args =
                    parse(
                            "submit",
                            "-t",
                            "kubernetes",
                            "-Dapplication.name=overrides-only",
                            "-Dapplication.worker-count=3",
                            "-Dkubernetes.image=example:latest",
                            "-c",
                            job.toString());
            args.setWait(wait);
            args.buildCommand().execute();
        }
        ArgumentCaptor<ApplicationSpecification> specification =
                ArgumentCaptor.forClass(ApplicationSpecification.class);
        verify(descriptor).deployApplication(specification.capture());
        assertEquals("overrides-only", specification.getValue().getName());
        assertEquals(3, specification.getValue().getWorkerCount());
        assertEquals("env {}", specification.getValue().getJobConfig());
        ArgumentCaptor<Map<String, String>> deploymentOptions = ArgumentCaptor.forClass(Map.class);
        int statusQueries = 0;
        if (wait) {
            statusQueries = 1;
        }
        verify(factory, times(1 + statusQueries)).create(deploymentOptions.capture());
        assertEquals("example:latest", deploymentOptions.getValue().get("kubernetes.image"));
        verify(descriptor, times(statusQueries)).getApplicationStatus("native-id");
        verify(descriptor, times(1 + statusQueries)).close();
    }

    @Test
    void validatesCommandBeforeLoadingAnyPlatformProvider() throws Exception {
        Path deploymentConfig = temporary.resolve("deployment.conf");
        Files.write(deploymentConfig, "platform.queue = default".getBytes(StandardCharsets.UTF_8));

        ApplicationCommandArgs cancel = command(ApplicationOperation.CANCEL, deploymentConfig);
        assertThrows(ParameterException.class, cancel::buildCommand);
        ApplicationCommandArgs cancelWithWait =
                command(ApplicationOperation.CANCEL, deploymentConfig);
        cancelWithWait.setId("application_1");
        cancelWithWait.setWait(true);
        ParameterException waitFailure =
                assertThrows(ParameterException.class, cancelWithWait::buildCommand);
        assertTrue(
                waitFailure
                        .getMessage()
                        .contains("--wait is supported only with submit or status"));

        ApplicationCommandArgs submit = command(ApplicationOperation.SUBMIT, deploymentConfig);
        assertThrows(ParameterException.class, submit::buildCommand);
        submit.setConfig(Files.writeString(temporary.resolve("job.conf"), "env {}").toString());
        assertTrue(submit.buildCommand() instanceof ApplicationExecuteCommand);
        ApplicationCommandArgs submitWithMissingJob =
                command(ApplicationOperation.SUBMIT, deploymentConfig);
        submitWithMissingJob.setConfig(
                deploymentConfig.getParent().resolve("missing-job.conf").toString());
        assertThrows(ParameterException.class, submitWithMissingJob::buildCommand);

        ApplicationCommandArgs status = command(ApplicationOperation.STATUS, deploymentConfig);
        status.setId("application_1");
        assertTrue(status.buildCommand() instanceof ApplicationExecuteCommand);
        status.setJobId(12L);
        assertThrows(ParameterException.class, status::buildCommand);
        status.setJobId(null);
        status.setRestoreJobId(100L);
        assertThrows(ParameterException.class, status::buildCommand);

        assertThrows(
                ParameterException.class,
                () -> new ApplicationCommandArgs.DeployTypeConverter().convert("standalone"));
        assertThrows(
                ParameterException.class,
                () -> new ApplicationCommandArgs.ApplicationOperationConverter().convert("delete"));

        StringBuilder usage = new StringBuilder();
        JCommander.newBuilder()
                .programName("seatunnel-application.sh")
                .addObject(new ApplicationCommandArgs())
                .build()
                .getUsageFormatter()
                .usage(usage);
        assertTrue(usage.toString().contains("--application-config"));
        assertTrue(usage.toString().contains("--restore-job-id"));
        assertTrue(usage.toString().contains("submit | status | cancel"));
        assertFalse(usage.toString().contains("--operation"));
        assertFalse(usage.toString().contains("--deployment-config"));
    }

    private ApplicationCommandArgs parse(String... arguments) {
        ApplicationCommandArgs args = new ApplicationCommandArgs();
        JCommander.newBuilder().addObject(args).build().parse(arguments);
        return args;
    }

    private ApplicationCommandArgs command(
            ApplicationOperation operation, Path deploymentConfiguration) {
        ApplicationCommandArgs arguments = new ApplicationCommandArgs();
        arguments.setOperation(operation);
        arguments.setTarget(DeployType.KUBERNETES);
        arguments.setApplicationConfig(deploymentConfiguration.toString());
        return arguments;
    }
}
