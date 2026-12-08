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
import org.apache.seatunnel.core.starter.exception.CommandException;
import org.apache.seatunnel.core.starter.seatunnel.args.ClientCommandArgs;
import org.apache.seatunnel.core.starter.utils.CommandLineUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.Arrays;

@Slf4j
public class SeaTunnelClient {
    private static final int HELP_EXIT_CODE = 0;

    public static void main(String[] args) throws CommandException {
        if (args.length > 0 && "rpc".equals(args[0])) {
            try {
                ZetaRpcCommand.run(Arrays.copyOfRange(args, 1, args.length));
                return;
            } catch (IOException | IllegalArgumentException e) {
                throw new CommandException("Zeta RPC command failed: " + e.getMessage(), e);
            }
        }
        ClientCommandArgs clientCommandArgs =
                CommandLineUtils.parse(
                        args,
                        new ClientCommandArgs(),
                        EngineType.SEATUNNEL.getStarterShellName(),
                        true,
                        ClientCommandArgs::validateCommandOptions,
                        HELP_EXIT_CODE);
        try {
            SeaTunnel.run(clientCommandArgs.buildCommand());
        } catch (Error e) {
            log.error("Exception StackTrace: {}", ExceptionUtils.getStackTrace(e));
            System.exit(1);
        }
    }
}
