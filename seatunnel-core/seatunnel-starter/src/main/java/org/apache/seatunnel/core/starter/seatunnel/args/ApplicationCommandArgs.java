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

package org.apache.seatunnel.core.starter.seatunnel.args;

import org.apache.seatunnel.common.constants.ApplicationOperation;
import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.command.CommandArgs;
import org.apache.seatunnel.core.starter.seatunnel.command.ApplicationExecuteCommand;
import org.apache.seatunnel.engine.common.runtime.DeployType;

import com.beust.jcommander.DynamicParameter;
import com.beust.jcommander.IStringConverter;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.ParameterException;
import com.beust.jcommander.Parameters;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@EqualsAndHashCode(callSuper = true)
@Data
@Parameters(separators = "=")
public class ApplicationCommandArgs extends CommandArgs {

    /** Default status poll interval while {@code --wait} blocks the client. */
    public static final long DEFAULT_WAIT_INTERVAL_MILLIS = 500L;

    @Parameter(
            description = "submit | status | cancel | stop",
            required = true,
            converter = ApplicationOperationConverter.class)
    private ApplicationOperation operation;

    @Parameter(
            names = {"-t", "--target"},
            description = "External resource platform: kubernetes",
            required = true,
            converter = DeployTypeConverter.class)
    private DeployType target;

    @Parameter(
            names = {"-c", "--config", "--add-config", "--job-id", "--restore-job-id"},
            listConverter = JobOptionConverter.class,
            description =
                    "Repeat -c FILE [--job-id ID] [--restore-job-id ID] for concurrent jobs. "
                            + "Use --add-config FILE to append jobs on application restore.")
    private List<Map.Entry<String, String>> jobOptions = new ArrayList<>();

    @Parameter(
            names = "--restore-application-id",
            description = "Resume unfinished jobs from a previous application")
    private String restoreApplicationId;

    @Parameter(names = "--savepoint", description = "Stop running jobs with savepoints (stop only)")
    private boolean savepoint;

    /** Keep the order of named arguments and treat a path containing commas as one value. */
    public static class JobOptionConverter
            implements IStringConverter<List<Map.Entry<String, String>>> {
        private final String option;

        public JobOptionConverter(String option) {
            this.option = option;
        }

        @Override
        public List<Map.Entry<String, String>> convert(String value) {
            return List.of(new AbstractMap.SimpleImmutableEntry<>(option, value));
        }
    }

    /** One -c/--add-config group. Omitted IDs are resolved once at submission. */
    @Getter
    public static final class JobArguments {
        private String config;
        private Long jobId;
        private Long restoreJobId;
        private boolean addition;

        private Long parseId(String key, String value, Long previous) {
            if (previous != null) {
                throw new ParameterException("Repeated " + key + " for the same job");
            }
            try {
                long id = Long.parseLong(value);
                if (id > 0) {
                    return id;
                }
            } catch (NumberFormatException ignored) {
                // Report the offending option without exposing its value.
            }
            throw new ParameterException(key + " requires a positive job ID");
        }
    }

    /** Accept legacy flags before a sole -c. Multiple jobs require IDs after each file. */
    public List<JobArguments> getJobs() {
        List<JobArguments> groups = new ArrayList<>();
        JobArguments job = new JobArguments();
        boolean leadingId = false;
        for (Map.Entry<String, String> option : jobOptions) {
            String key = option.getKey();
            String value = option.getValue();
            if ("--job-id".equals(key)) {
                job.jobId = job.parseId(key, value, job.jobId);
            } else if ("--restore-job-id".equals(key)) {
                job.restoreJobId = job.parseId(key, value, job.restoreJobId);
            } else {
                if (job.config == null) {
                    leadingId = job.jobId != null || job.restoreJobId != null;
                } else {
                    if (leadingId) {
                        throw new ParameterException(
                                "For multiple jobs, place each job ID after its configuration");
                    }
                    groups.add(job);
                    job = new JobArguments();
                }
                job.config = value;
                job.addition = "--add-config".equals(key);
            }
        }
        if (!jobOptions.isEmpty()) {
            groups.add(job);
        }
        return groups;
    }

    public String getConfig() {
        return getJobs().stream().findFirst().map(JobArguments::getConfig).orElse(null);
    }

    public Long getJobId() {
        return getJobs().stream().findFirst().map(JobArguments::getJobId).orElse(null);
    }

    public Long getRestoreJobId() {
        return getJobs().stream().findFirst().map(JobArguments::getRestoreJobId).orElse(null);
    }

    public void setConfig(String config) {
        jobOptions.removeIf(entry -> "-c".equals(entry.getKey()));
        setOption("--config", config);
    }

    public void setJobId(Long jobId) {
        setOption("--job-id", jobId);
    }

    public void setRestoreJobId(Long restoreJobId) {
        setOption("--restore-job-id", restoreJobId);
    }

    private void setOption(String key, Object value) {
        jobOptions.removeIf(entry -> key.equals(entry.getKey()));
        if (value != null) {
            jobOptions.add(new AbstractMap.SimpleImmutableEntry<>(key, value.toString()));
        }
    }

    @Parameter(
            names = {"-a", "--application-config"},
            description =
                    "Optional HOCON deployment file, e.g. application.config (not the job file)")
    private String applicationConfig;

    @Parameter(
            names = "--id",
            description = "Platform application ID (required for status/cancel/stop)")
    private String id;

    @Parameter(
            names = "--wait",
            description = "Wait for completion (submit/status only; default: return immediately)")
    private boolean wait;

    @Parameter(
            names = "--wait-timeout",
            description =
                    "Maximum time in milliseconds that --wait polls for a terminal status before failing with the last observed status; 0 waits indefinitely (default: 0)")
    private Long waitTimeoutMillis;

    @Parameter(
            names = "--wait-interval",
            description = "Status poll interval in milliseconds while --wait blocks (default: 500)")
    private Long waitIntervalMillis;

    @DynamicParameter(
            names = "-D",
            description = "Override a non-sensitive deployment option: -Dkey=value")
    private Map<String, String> options = new LinkedHashMap<>();

    @Override
    public Command<?> buildCommand() {
        validateCommandOptions();
        return new ApplicationExecuteCommand(this);
    }

    /**
     * Validates command-specific arguments before reading files or opening platform connections.
     *
     * @throws ParameterException when the combination of arguments is invalid, so the caller
     *     reports it through the usage path instead of a stack trace
     */
    public void validateCommandOptions() {
        if (applicationConfig != null) {
            requireFile(applicationConfig, "--application-config");
        }
        validateWaitOptions();
        if (savepoint && operation != ApplicationOperation.STOP) {
            throw new ParameterException("--savepoint is supported only with stop");
        }
        if (operation == ApplicationOperation.SUBMIT) {
            validateSubmitOptions();
        } else {
            validateControlOptions();
        }
    }

    /**
     * Checks an explicitly supplied job file and rejects an application ID for submission.
     * Deployment configuration remains optional here so complete {@code -D} options can supply it.
     */
    private void validateSubmitOptions() {
        if (restoreApplicationId != null && restoreApplicationId.isBlank()) {
            throw new ParameterException(
                    "--restore-application-id requires a previous application ID");
        }
        List<JobArguments> jobs = getJobs();
        if (restoreApplicationId == null && jobs.isEmpty()) {
            throw new ParameterException("submit requires -c FILE or --restore-application-id ID");
        }
        for (JobArguments job : jobs) {
            if (job.config == null) {
                throw new ParameterException("--job-id and --restore-job-id require a job file");
            }
            if (job.addition) {
                if (restoreApplicationId == null) {
                    throw new ParameterException("--add-config requires --restore-application-id");
                }
                requireFile(job.config, "--add-config");
            } else {
                if (restoreApplicationId != null) {
                    throw new ParameterException(
                            "Use --add-config to append jobs when restoring an application");
                }
                requireFile(job.config, "--config");
            }
        }
        if (id != null) {
            throw new ParameterException("submit does not accept --id");
        }
    }

    private void validateControlOptions() {
        if (id == null || id.trim().isEmpty()) {
            throw new ParameterException("status/cancel/stop require --id");
        }
        if (!jobOptions.isEmpty() || restoreApplicationId != null) {
            throw new ParameterException("Job options are supported only with submit");
        }
        if (wait && operation != ApplicationOperation.STATUS) {
            throw new ParameterException("--wait is supported only with submit or status");
        }
    }

    /**
     * Requires a nonnegative timeout and a positive poll interval when explicitly supplied. Both
     * timing options require {@code --wait}; a zero timeout allows indefinite waiting.
     */
    private void validateWaitOptions() {
        if (waitTimeoutMillis != null && waitTimeoutMillis < 0) {
            throw new ParameterException("--wait-timeout must not be negative");
        }
        if (waitIntervalMillis != null && waitIntervalMillis < 1) {
            throw new ParameterException("--wait-interval must be positive");
        }
        if (!wait && (waitTimeoutMillis != null || waitIntervalMillis != null)) {
            throw new ParameterException("--wait-timeout and --wait-interval require --wait");
        }
    }

    /** @return configured wait timeout in milliseconds, or {@code 0} to wait indefinitely */
    public long resolvedWaitTimeoutMillis() {
        return waitTimeoutMillis == null ? 0L : waitTimeoutMillis;
    }

    /** @return configured poll interval in milliseconds, or the default interval */
    public long resolvedWaitIntervalMillis() {
        return waitIntervalMillis == null ? DEFAULT_WAIT_INTERVAL_MILLIS : waitIntervalMillis;
    }

    private static void requireFile(String path, String option) {
        if (!Files.isRegularFile(Paths.get(path))) {
            throw new ParameterException(option + " file does not exist: " + path);
        }
    }

    public static class ApplicationOperationConverter
            implements IStringConverter<ApplicationOperation> {

        @Override
        public ApplicationOperation convert(String value) {
            if (value != null) {
                for (ApplicationOperation operation : ApplicationOperation.values()) {
                    if (operation.getOperation().equalsIgnoreCase(value.trim())) {
                        return operation;
                    }
                }
            }
            throw new ParameterException(
                    "Unsupported operation '"
                            + value
                            + "'. Currently only [submit, cancel, status, stop] are supported!");
        }
    }

    public static class DeployTypeConverter implements IStringConverter<DeployType> {

        @Override
        public DeployType convert(String value) {
            if (value != null && DeployType.KUBERNETES.name().equalsIgnoreCase(value.trim())) {
                return DeployType.KUBERNETES;
            }
            if (value != null && DeployType.STANDALONE.name().equalsIgnoreCase(value.trim())) {
                throw new ParameterException(
                        "Use seatunnel.sh for standalone jobs; the application target is kubernetes");
            }
            throw new ParameterException(
                    "Unsupported target '"
                            + value
                            + "'. Currently only [kubernetes] is supported!");
        }
    }
}
