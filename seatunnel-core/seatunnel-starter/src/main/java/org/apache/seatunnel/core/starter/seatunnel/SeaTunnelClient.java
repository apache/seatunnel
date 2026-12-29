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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.shade.org.apache.commons.lang3.exception.ExceptionUtils;

import org.apache.seatunnel.common.constants.EngineType;
import org.apache.seatunnel.core.starter.SeaTunnel;
import org.apache.seatunnel.core.starter.command.Command;
import org.apache.seatunnel.core.starter.constants.SeaTunnelStarterConstants;
import org.apache.seatunnel.core.starter.enums.OutputFormat;
import org.apache.seatunnel.core.starter.exception.CommandException;
import org.apache.seatunnel.core.starter.seatunnel.args.ClientCommandArgs;
import org.apache.seatunnel.core.starter.seatunnel.command.SeaTunnelConfValidateCommand;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SeaTunnelClient {

    public static void main(String[] args) throws CommandException {
        ClientCommandArgs clientCommandArgs =
                CommandLineUtils.parse(
                        args,
                        new ClientCommandArgs(),
                        EngineType.SEATUNNEL.getStarterShellName(),
                        true,
                        ClientCommandArgs::validateCommandOptions,
                        SeaTunnelStarterConstants.HELP_EXIT_CODE);
        try {
            Command<?> command = clientCommandArgs.buildCommand();
            if (clientCommandArgs.getOutputFormat() == OutputFormat.JSON
                    && command instanceof SeaTunnelConfValidateCommand) {
                int exitCode = ((SeaTunnelConfValidateCommand) command).executeForExitCode();
                if (exitCode != 0) {
                    System.exit(exitCode);
                }
                return;
            }
            SeaTunnel.run(command);
        } catch (Error e) {
            log.error("Exception StackTrace: {}", ExceptionUtils.getStackTrace(e));
            System.exit(1);
        }
    }
}
