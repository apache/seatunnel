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

package org.apache.seatunnel.core.starter.utils;

import org.apache.seatunnel.core.starter.command.CommandArgs;
import org.apache.seatunnel.core.starter.command.UsageFormatter;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.ParameterException;

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static org.apache.seatunnel.core.starter.constants.SeaTunnelStarterConstants.USAGE_EXIT_CODE;

public class CommandLineUtils {

    private CommandLineUtils() {
        throw new UnsupportedOperationException(
                "CommandLineUtils is a utility class and cannot be instantiated");
    }

    public static <T extends CommandArgs> T parse(String[] args, T obj) {
        return parse(args, obj, null, false);
    }

    public static <T extends CommandArgs> T parse(
            String[] args, T obj, String programName, boolean acceptUnknownOptions) {
        return parse(args, obj, programName, acceptUnknownOptions, ignored -> {});
    }

    /**
     * Parses arguments for entrypoints that run no command-specific validation, letting the caller
     * choose the exit code for a served help request. Invalid arguments still use the usage exit
     * code.
     */
    public static <T extends CommandArgs> T parse(
            String[] args,
            T obj,
            String programName,
            boolean acceptUnknownOptions,
            int helpExitCode) {
        return parse(args, obj, programName, acceptUnknownOptions, ignored -> {}, helpExitCode);
    }

    /**
     * Parses command-line arguments and runs command-specific validation through the same usage
     * error path as JCommander validation.
     */
    public static <T extends CommandArgs> T parse(
            String[] args,
            T obj,
            String programName,
            boolean acceptUnknownOptions,
            Consumer<T> commandValidator) {
        return parse(
                args, obj, programName, acceptUnknownOptions, commandValidator, USAGE_EXIT_CODE);
    }

    /**
     * Parses arguments with an explicit help exit code. The default overloads retain the usage exit
     * code expected by the Spark and Flink launchers; direct entrypoints may opt in to a zero exit
     * code for help. Invalid arguments always use the usage exit code.
     */
    public static <T extends CommandArgs> T parse(
            String[] args,
            T obj,
            String programName,
            boolean acceptUnknownOptions,
            Consumer<T> commandValidator,
            int helpExitCode) {
        List<String> list = Arrays.asList(args);
        if (list.contains("-can")
                || list.contains("--cancel")
                || list.contains("--cancel-job")
                || list.contains("-f")
                || list.contains("--force-cancel")
                || list.contains("--force-cancel-job")) {
            // When acceptUnknown Options is true, the List parameter cannot be parsed.
            // For details, please refer to the official code JCommander.class#DefaultVariableArity
            acceptUnknownOptions = false;
        }
        JCommander jCommander =
                JCommander.newBuilder()
                        .programName(programName)
                        .addObject(obj)
                        .acceptUnknownOptions(acceptUnknownOptions)
                        .build();
        try {
            jCommander.parse(args);
            // The args is not belongs to SeaTunnel, add into engine original parameters
            obj.setOriginalParameters(jCommander.getUnknownOptions());
            // Help must short-circuit before command validation: a bare --help has no
            // operation/id, and validating it would report an unrelated argument error.
            if (obj.isHelp()) {
                exit(jCommander, helpExitCode);
            }
            commandValidator.accept(obj);
        } catch (ParameterException e) {
            System.err.println(e.getLocalizedMessage());
            exit(jCommander, USAGE_EXIT_CODE);
        }
        return obj;
    }

    private static void exit(JCommander jCommander, int exitCode) {
        jCommander.setUsageFormatter(new UsageFormatter(jCommander));
        jCommander.usage();
        System.exit(exitCode);
    }
}
