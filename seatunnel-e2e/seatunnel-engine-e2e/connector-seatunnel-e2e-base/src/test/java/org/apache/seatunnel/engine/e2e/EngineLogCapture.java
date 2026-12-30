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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Captures what a worker's {@link TaskExecutionService} and a master's {@link CoordinatorService}
 * log, so an asynchronous task-state report can be observed at both ends of the real notification
 * RPC without stubbing anything. The engine routes Hazelcast's {@code ILogger} to Log4j2, and
 * master and worker share this JVM's Log4j2 context, so a single appender sees both nodes.
 *
 * <p>Dedicated {@code INFO}-level logger configurations are registered for the two loggers so the
 * assertions do not depend on the level the surrounding Log4j2 configuration happens to give them;
 * they stay additive, so the regular console output is unchanged, and they are removed again by
 * {@link #close()}.
 */
final class EngineLogCapture extends AbstractAppender implements AutoCloseable {

    /**
     * Upper bound for the asynchronous part of a deployment: the completion callback on the
     * worker's executor, the {@code NotifyTaskStatusOperation} round trip to the master and, on a
     * freshly started master, the 1s retry the worker performs while the master is still finishing
     * its job restore. Generous on purpose so a test fails on a real defect, not on CI load.
     */
    static final long ASYNC_REPORT_TIMEOUT_SECONDS = 60;

    private static final String[] CAPTURED_LOGGERS = {
        TaskExecutionService.class.getName(), CoordinatorService.class.getName()
    };

    private final LoggerContext loggerContext;

    /** One entry per captured event: logger name, message and the cause chain, if any. */
    private final List<String> lines = new CopyOnWriteArrayList<>();

    private EngineLogCapture(LoggerContext loggerContext) {
        super(
                "EngineLogCapture",
                null,
                PatternLayout.createDefaultLayout(),
                false,
                new Property[0]);
        this.loggerContext = loggerContext;
    }

    static EngineLogCapture install() {
        LoggerContext loggerContext = (LoggerContext) LogManager.getContext(false);
        EngineLogCapture capture = new EngineLogCapture(loggerContext);
        capture.start();
        Configuration configuration = loggerContext.getConfiguration();
        for (String loggerName : CAPTURED_LOGGERS) {
            LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.INFO, true);
            loggerConfig.addAppender(capture, Level.INFO, null);
            configuration.addLogger(loggerName, loggerConfig);
        }
        loggerContext.updateLoggers();
        return capture;
    }

    @Override
    public void append(LogEvent event) {
        StringBuilder line =
                new StringBuilder(event.getLoggerName())
                        .append(' ')
                        .append(event.getMessage().getFormattedMessage());
        for (Throwable thrown = event.getThrown(); thrown != null; thrown = thrown.getCause()) {
            line.append(" | ").append(thrown);
        }
        lines.add(line.toString());
    }

    /**
     * Whether the given logger has emitted an event whose message or cause chain contains all of
     * the given fragments.
     */
    boolean contains(String loggerName, String... fragments) {
        String loggerPrefix = loggerName + " ";
        return lines.stream()
                .anyMatch(
                        line ->
                                line.startsWith(loggerPrefix)
                                        && Arrays.stream(fragments).allMatch(line::contains));
    }

    /**
     * Waits until the asynchronous completion of the group with the given location has been
     * observed at both ends of the real notification path: the worker completed the group with the
     * expected state and handed it to {@code notifyTaskStatusToMaster}, the master's {@link
     * CoordinatorService} received that state for that location, and the worker stopped retrying
     * once the master answered that the synthetic job is not running.
     */
    static void awaitReportedToMaster(
            EngineLogCapture engineLog,
            TaskGroupLocation location,
            ExecutionState expectedState,
            long jobId) {
        Awaitility.await()
                .atMost(ASYNC_REPORT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            TaskExecutionService.class.getName(),
                                            "Task "
                                                    + location
                                                    + " complete with state "
                                                    + expectedState),
                                    "The worker must complete "
                                            + location
                                            + " with "
                                            + expectedState);
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            CoordinatorService.class.getName(),
                                            "Received task end from execution "
                                                    + location
                                                    + ", state "
                                                    + expectedState),
                                    "The master must receive "
                                            + expectedState
                                            + " for "
                                            + location
                                            + " through NotifyTaskStatusOperation");
                            Assertions.assertTrue(
                                    engineLog.contains(
                                            TaskExecutionService.class.getName(),
                                            "can't find job",
                                            "Job " + jobId + " not running"),
                                    "The worker must stop retrying the report for job "
                                            + jobId
                                            + " once the master answers JobNotFoundException");
                        });
    }

    @Override
    public void close() {
        Configuration configuration = loggerContext.getConfiguration();
        for (String loggerName : CAPTURED_LOGGERS) {
            configuration.removeLogger(loggerName);
        }
        loggerContext.updateLoggers();
        stop();
    }
}
