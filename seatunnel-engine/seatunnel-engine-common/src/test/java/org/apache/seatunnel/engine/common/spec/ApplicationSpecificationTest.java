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

package org.apache.seatunnel.engine.common.spec;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.server.ApplicationOptions;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApplicationSpecificationTest {
    @TempDir Path temporary;

    @Test
    void loadsNestedApplicationFileAndResolvesOverridesWithoutCli() throws Exception {
        Path application = temporary.resolve("application.config");
        Files.write(
                application,
                ("application { name = demo, worker-count = 2 }\n"
                                + "application.worker.slots = ${application.worker-count}\n"
                                + "platform { queue = ${queue} }\n")
                        .getBytes(StandardCharsets.UTF_8));
        Map<String, String> overrides = new HashMap<>();
        overrides.put(ApplicationOptions.WORKER_COUNT.key(), "3");
        overrides.put("queue", "analytics");
        Map<String, String> loaded = SeatunnelApplicationConfig.load(application, overrides);
        assertEquals("demo", loaded.get(ApplicationOptions.NAME.key()));
        assertEquals("3", loaded.get(ApplicationOptions.WORKER_COUNT.key()));
        assertEquals("3", loaded.get(ApplicationOptions.WORKER_SLOTS.key()));
        assertEquals("analytics", loaded.get("platform.queue"));
        assertEquals(2, overrides.size());
        assertFalse(overrides.containsKey(ApplicationOptions.NAME.key()));
        assertFalse(loaded.containsKey(ApplicationOptions.MASTER_PORT.key()));
    }

    @Test
    void loadsOverridesWithoutDiscoveringAnApplicationFile() {
        Map<String, String> overrides = Collections.singletonMap("platform.queue", "batch");
        Map<String, String> loaded = SeatunnelApplicationConfig.load(null, overrides);
        assertEquals(overrides, loaded);
        loaded.put("platform.queue", "changed");
        assertEquals("batch", overrides.get("platform.queue"));
        assertTrue(SeatunnelApplicationConfig.load(null, Collections.emptyMap()).isEmpty());
    }

    @Test
    void rejectsUnreadableMalformedAndUnresolvedApplicationFiles() throws Exception {
        Path application = temporary.resolve("application.config");
        assertThrows(
                ConfigException.class,
                () -> SeatunnelApplicationConfig.load(application, Collections.emptyMap()));
        Files.write(application, "application { invalid".getBytes(StandardCharsets.UTF_8));
        assertThrows(
                ConfigException.class,
                () -> SeatunnelApplicationConfig.load(application, Collections.emptyMap()));
        Files.write(
                application,
                "application.name = ${missing-application-name}".getBytes(StandardCharsets.UTF_8));
        assertThrows(
                ConfigException.class,
                () -> SeatunnelApplicationConfig.load(application, Collections.emptyMap()));
    }

    @Test
    void readsJobFileIndependentlyOfDeploymentOverrides() throws Exception {
        Path job = temporary.resolve("job.config");
        Files.write(job, "env.parallelism = 1".getBytes(StandardCharsets.UTF_8));
        Map<String, String> options = new HashMap<>();
        options.put("env.parallelism", "99");
        options.put(ApplicationOptions.WORKER_COUNT.key(), "3");
        ApplicationSpecification specification = SeatunnelApplicationConfig.parse(job, options);
        assertEquals(
                1,
                ConfigFactory.parseString(specification.getJobConfig()).getInt("env.parallelism"));
        assertEquals(3, specification.getWorkerCount());
        assertThrows(
                ConfigException.class,
                () ->
                        SeatunnelApplicationConfig.parse(
                                temporary.resolve("missing-job.config"), options));
    }

    @Test
    void roundTripsResolvedApplicationFieldsWithoutPlatformOptions() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(ApplicationOptions.NAME.key(), "sync-job");
        options.put(ApplicationOptions.WORKER_COUNT.key(), "3");
        options.put(ApplicationOptions.WORKER_MEMORY_MB.key(), "2048");
        options.put(ApplicationOptions.WORKER_CPU_CORES.key(), "2");
        options.put(ApplicationOptions.WORKER_SLOTS.key(), "4");
        options.put(ApplicationOptions.STARTUP_TIMEOUT_MILLIS.key(), "90000");
        options.put(ApplicationOptions.MASTER_MEMORY_MB.key(), "4096");
        options.put(ApplicationOptions.MASTER_CPU_CORES.key(), "3");
        options.put(ApplicationOptions.MASTER_PORT.key(), "5802");
        options.put("platform.queue", "batch");
        String job = "env { job.mode=BATCH }\nsource { FakeSource { row.num=5 } }\n";
        ApplicationSpecification original = SeatunnelApplicationConfig.parse(job, options);
        Properties localized = SeatunnelApplicationConfig.toProperties(original);
        assertEquals("V1", localized.getProperty("format.version"));
        localized.remove("job.count"); // Legacy single-job localization
        ApplicationSpecification copy = SeatunnelApplicationConfig.fromProperties(localized);
        assertEquals("sync-job", copy.getName());
        assertEquals(job, copy.getJobConfig());
        assertEquals(3, copy.getWorkerCount());
        assertEquals(new WorkerSpecification(2048, 2, 4), copy.getWorkerSpecification());
        assertEquals(90000L, copy.getStartupTimeoutMillis());
        assertEquals(4096, copy.getMasterMemoryMb());
        assertEquals(3, copy.getMasterCpuCores());
        assertEquals(5802, copy.getMasterPort());
        assertFalse(localized.containsKey("platform.queue"));
        assertEquals(original.getJobId(), copy.getJobId());
        assertTrue(copy.getJobId() > 0);
        options.put(ApplicationOptions.NAME.key(), "mutated");
        assertEquals("sync-job", original.getName());
    }

    private ApplicationSpecification jobs(List<Path> files, Map<String, String> options) {
        return SeatunnelApplicationConfig.forJobs(
                List.of(
                        SeatunnelApplicationConfig.readJob(files.get(0), 100L, 20L),
                        SeatunnelApplicationConfig.readJob(files.get(1), null, null)),
                options);
    }

    @Test
    void roundTripsEachNativeIdAndVerbatimJobInSubmissionOrder() throws Exception {
        Path first = Files.writeString(temporary.resolve("a.conf"), "env { job.name = \"同步\" }");
        Path second =
                Files.writeString(temporary.resolve("b.conf"), "env { token = ${RUNTIME_SECRET} }");
        ApplicationSpecification spec =
                SeatunnelApplicationConfig.restoreApplication(
                        "earlier",
                        List.of(
                                SeatunnelApplicationConfig.readJob(first, 100L, 20L),
                                SeatunnelApplicationConfig.readJob(second, null, null)),
                        Map.of());
        Properties properties = SeatunnelApplicationConfig.toProperties(spec.toBuilder().build());
        assertEquals("2", properties.getProperty("job.count"));
        assertEquals(Files.readString(first), properties.getProperty("job.config"));
        ApplicationSpecification restored = SeatunnelApplicationConfig.fromProperties(properties);
        assertEquals("earlier", restored.getRestoreApplicationId());
        List<JobSpecification> jobs = restored.getJobs();
        assertEquals(2, jobs.size());
        assertEquals(20L, jobs.get(0).getRestoreJobId().longValue());
        assertThrows(IllegalStateException.class, restored::getJobId);
        assertEquals(Files.readString(first), jobs.get(0).getJobConfig());
        assertEquals(Files.readString(second), jobs.get(1).getJobConfig());
        assertNotEquals(jobs.get(0).getJobId(), jobs.get(1).getJobId());
        assertThrows(UnsupportedOperationException.class, jobs::clear);
        for (int i = 0; i < jobs.size(); i++) {
            assertEquals(spec.getJobs().get(i).getJobId(), jobs.get(i).getJobId());
        }
        properties.setProperty(
                "application.job-id.1", properties.getProperty("application.job-id"));
        assertThrows(
                IOException.class, () -> SeatunnelApplicationConfig.fromProperties(properties));
        properties.remove("application.job-id.1");
        assertThrows(
                IOException.class, () -> SeatunnelApplicationConfig.fromProperties(properties));
    }

    @Test
    void rejectsAmbiguousIdentitiesAndInvalidFilesBeforeDeployment() throws Exception {
        Path first = Files.writeString(temporary.resolve("first.conf"), "env {}");
        Path second = Files.writeString(temporary.resolve("second.conf"), "env {}");
        for (String key : List.of("application.job-id", "application.restore-job-id")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> jobs(List.of(first, second), Map.of(key, "56")));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SeatunnelApplicationConfig.parse(
                                first, Map.of("application.restore-application-id", "old")));
        Files.writeString(second, " ");
        assertThrows(
                IllegalArgumentException.class,
                () -> jobs(List.of(first, second), Collections.emptyMap()));
        Files.writeString(second, "env {");
        assertThrows(
                ConfigException.class, () -> jobs(List.of(first, second), Collections.emptyMap()));
    }

    @Test
    void rejectsInvalidResourcesBeforeSubmittingToPlatform() {
        for (String key :
                new String[] {
                    ApplicationOptions.WORKER_COUNT.key(),
                    ApplicationOptions.WORKER_MEMORY_MB.key(),
                    ApplicationOptions.WORKER_CPU_CORES.key(),
                    ApplicationOptions.WORKER_SLOTS.key(),
                    ApplicationOptions.MASTER_MEMORY_MB.key(),
                    ApplicationOptions.MASTER_CPU_CORES.key(),
                    ApplicationOptions.STARTUP_TIMEOUT_MILLIS.key(),
                    ApplicationOptions.MASTER_PORT.key(),
                    "application.job-id",
                    "application.restore-job-id"
                }) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            SeatunnelApplicationConfig.parse(
                                    "source {}", Collections.singletonMap(key, "0")),
                    key);
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SeatunnelApplicationConfig.parse(
                                "source {}",
                                Collections.singletonMap(
                                        ApplicationOptions.MASTER_PORT.key(), "65536")));
    }

    @Test
    void resolvesCommonDefaultsWithoutRequiringPlatformSettings() {
        ApplicationSpecification specification =
                SeatunnelApplicationConfig.parse("source {}", Collections.emptyMap());
        assertEquals("seatunnel", specification.getName());
        assertEquals(1, specification.getWorkerCount());
        assertEquals(5801, specification.getMasterPort());
    }

    @Test
    void validatesRecoveryIdentityWithoutReusingTheSourceJobId() {
        JobSpecification job = new JobSpecification(101L, "source {}", 100L);
        ApplicationSpecification specification =
                SeatunnelApplicationConfig.forJobs(List.of(job), Map.of());
        assertEquals(101L, specification.getJobId());
        assertEquals(100L, specification.getRestoreJobId().longValue());
        assertThrows(
                IllegalArgumentException.class,
                () -> new JobSpecification(101L, "source {}", 101L));
        assertThrows(
                IllegalArgumentException.class,
                () -> SeatunnelApplicationConfig.parse("   ", Map.of()));
    }

    @Test
    void rejectsUnrecognizedLocalizedFormat() throws Exception {
        Properties properties = new Properties();
        properties.setProperty("format.version", "1");
        assertThrows(
                IOException.class, () -> SeatunnelApplicationConfig.fromProperties(properties));
        properties.setProperty("format.version", "V1");
        assertThrows(
                IOException.class, () -> SeatunnelApplicationConfig.fromProperties(properties));
    }
}
