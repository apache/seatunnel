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

import org.apache.seatunnel.common.constants.ApplicationOperation;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.exception.CommandExecuteException;
import org.apache.seatunnel.core.starter.seatunnel.args.ApplicationCommandArgs;
import org.apache.seatunnel.core.starter.seatunnel.args.ApplicationCommandArgs.JobArguments;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.deployment.ApplicationClusterDeployer;
import org.apache.seatunnel.engine.client.deployment.ApplicationClusterDescriptorFactory;
import org.apache.seatunnel.engine.client.deployment.ClusterClientServiceLoader;
import org.apache.seatunnel.engine.client.deployment.ClusterDescriptor;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.config.spec.JobSpecification;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.job.JobStatusData;
import org.apache.seatunnel.engine.common.runtime.ApplicationStatus;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Executes application submit, status, and cancellation operations against an external platform.
 */
public class ApplicationExecuteCommand implements Command<ApplicationCommandArgs> {

    /** The platform cannot determine whether the application succeeded or failed. */
    public static final int UNKNOWN_STATUS_EXIT_CODE = 2;

    private final ApplicationCommandArgs applicationCommandArgs;
    private int exitCode;

    /** Returns the CLI outcome after execution without changing the reported application status. */
    public int getExitCode() {
        return exitCode;
    }

    public ApplicationExecuteCommand(ApplicationCommandArgs applicationCommandArgs) {
        this.applicationCommandArgs = applicationCommandArgs;
    }

    @Override
    public void execute() throws CommandExecuteException {
        exitCode = 0;
        try {
            Map<String, String> options = resolveOptions();
            ClusterClientServiceLoader clientServiceLoader = new ClusterClientServiceLoader();
            String applicationId = applicationCommandArgs.getId();
            ApplicationOperation operation = applicationCommandArgs.getOperation();
            if (operation == ApplicationOperation.SUBMIT) {
                applicationId = submit(options, applicationCommandArgs.getJobs());
                if (!applicationCommandArgs.isWait()) {
                    return;
                }
                printStatus(clientServiceLoader, options, applicationId);
            } else if (operation == ApplicationOperation.STOP
                    && applicationCommandArgs.isSavepoint()) {
                System.out.println("Application ID: " + applicationId);
                stopApplication(clientServiceLoader, options, applicationId);
            } else if (operation == ApplicationOperation.CANCEL
                    || operation == ApplicationOperation.STOP) {
                System.out.println("Application ID: " + applicationId);
                cancelApplication(clientServiceLoader, options, applicationId);
            } else if (operation == ApplicationOperation.STATUS) {
                System.out.println("Application ID: " + applicationId);
                printStatus(clientServiceLoader, options, applicationId);
            } else {
                throw new CommandExecuteException(
                        "Unsupported application operation: " + operation);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CommandExecuteException("Application command was interrupted", e);
        } catch (Exception e) {
            throw new CommandExecuteException("Application command failed", e);
        }
    }

    /** Request native savepoints for all running jobs without deleting the owner Job. */
    private <ID> void stopApplication(
            ClusterClientServiceLoader loader, Map<String, String> options, String id)
            throws Exception {
        ApplicationClusterDescriptorFactory<ID> factory =
                loader.getClusterClientFactory(applicationCommandArgs.getTarget());
        ID applicationId = factory.parseApplicationId(id);
        try (ClusterDescriptor<ID> descriptor = factory.create(options);
                SeaTunnelClient client = descriptor.retrieve(applicationId).getClusterClient()) {
            JobClient jobClient = client.getJobClient();
            List<JobStatusData> jobs =
                    JsonUtils.toList(jobClient.listJobStatus(false), JobStatusData.class);
            jobs.removeIf(
                    job ->
                            job.getJobStatus() == JobStatus.FINISHED
                                    || job.getJobStatus() == JobStatus.SAVEPOINT_DONE);
            if (jobs.isEmpty()
                    || jobs.stream().anyMatch(job -> job.getJobStatus() != JobStatus.RUNNING)) {
                throw new CommandExecuteException(
                        "Wait until all unfinished jobs are RUNNING before stopping " + id);
            }
            CompletableFuture.allOf(
                            jobs.stream()
                                    .map(
                                            job ->
                                                    CompletableFuture.runAsync(
                                                            () ->
                                                                    jobClient.savePointJob(
                                                                            job.getJobId())))
                                    .toArray(CompletableFuture[]::new))
                    .get();
            System.out.println("Savepoints requested for " + jobs.size() + " jobs");
        }
    }

    private <ID> void cancelApplication(
            ClusterClientServiceLoader clientServiceLoader, Map<String, String> options, String id)
            throws Exception {
        ApplicationClusterDescriptorFactory<ID> factory =
                clientServiceLoader.getClusterClientFactory(applicationCommandArgs.getTarget());
        ID applicationId = factory.parseApplicationId(id);
        try (ClusterDescriptor<ID> descriptor = factory.create(options)) {
            descriptor.cancelApplication(applicationId);
            System.out.println("Cancellation requested");
        }
    }

    private <ID> void printStatus(
            ClusterClientServiceLoader clientServiceLoader, Map<String, String> options, String id)
            throws Exception {
        ApplicationClusterDescriptorFactory<ID> factory =
                clientServiceLoader.getClusterClientFactory(applicationCommandArgs.getTarget());
        ID applicationId = factory.parseApplicationId(id);
        try (ClusterDescriptor<ID> descriptor = factory.create(options)) {
            ApplicationStatus status = getStatus(descriptor, applicationId);
            System.out.println("Status: " + status);
            if (applicationCommandArgs.isWait() && status == ApplicationStatus.UNKNOWN) {
                exitCode = UNKNOWN_STATUS_EXIT_CODE;
                System.err.println(
                        "Application outcome is unknown; success or failure cannot be determined.");
            }
            if (applicationCommandArgs.isWait() && status.isFailure()) {
                throw new CommandExecuteException(
                        "Application finished with an unsuccessful status");
            }
        }
    }

    /**
     * Reads one platform status; with {@code --wait} it polls until a terminal status or the
     * configured client-side timeout.
     */
    <ID> ApplicationStatus getStatus(ClusterDescriptor<ID> descriptor, ID applicationId)
            throws Exception {
        ApplicationStatus status = descriptor.getApplicationStatus(applicationId);
        if (!applicationCommandArgs.isWait()) {
            return status;
        }
        long waitTimeoutMillis = applicationCommandArgs.resolvedWaitTimeoutMillis();
        long deadline =
                waitTimeoutMillis > 0
                        ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeoutMillis)
                        : 0L;
        while (!status.isTerminal() && status != ApplicationStatus.UNKNOWN) {
            if (deadline != 0L && System.nanoTime() >= deadline) {
                throw new CommandExecuteException(
                        "Timed out after "
                                + waitTimeoutMillis
                                + " ms waiting for application "
                                + applicationId
                                + "; last status: "
                                + status);
            }
            Thread.sleep(applicationCommandArgs.resolvedWaitIntervalMillis());
            status = descriptor.getApplicationStatus(applicationId);
        }
        return status;
    }

    private Map<String, String> resolveOptions() {
        String applicationConfig = applicationCommandArgs.getApplicationConfig();
        Path deployment = null;
        if (applicationConfig != null) {
            deployment = Paths.get(applicationConfig);
        }
        return SeatunnelApplicationConfig.load(deployment, applicationCommandArgs.getOptions());
    }

    private ApplicationSpecification resolveSubmission(
            Map<String, String> options, List<JobArguments> groups) {
        List<JobSpecification> jobs = new ArrayList<>();
        for (JobArguments group : groups) {
            Path file = Paths.get(group.getConfig());
            JobSpecification job =
                    SeatunnelApplicationConfig.readJob(
                            file, group.getJobId(), group.getRestoreJobId());
            jobs.add(job);
        }
        String source = applicationCommandArgs.getRestoreApplicationId();
        if (source != null) {
            return SeatunnelApplicationConfig.restoreApplication(source, jobs, options);
        }
        return SeatunnelApplicationConfig.forJobs(jobs, options);
    }

    private String submit(Map<String, String> options, List<JobArguments> groups) throws Exception {
        ApplicationSpecification specification = resolveSubmission(options, groups);
        ApplicationClusterDeployer deployer =
                new ApplicationClusterDeployer(
                        applicationCommandArgs.getTarget(), specification, options);
        String applicationId = deployer.run().toString();
        System.out.println("Application ID: " + applicationId);
        for (int index = 0; index < specification.getJobs().size(); index++) {
            String message = "Job ID: " + specification.getJobs().get(index).getJobId();
            if (groups.size() > 1) {
                message += " (" + groups.get(index).getConfig() + ")";
            }
            System.out.println(message);
        }
        return applicationId;
    }
}
