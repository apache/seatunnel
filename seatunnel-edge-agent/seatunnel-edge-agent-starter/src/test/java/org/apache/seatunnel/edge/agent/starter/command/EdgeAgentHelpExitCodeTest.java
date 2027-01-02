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

package org.apache.seatunnel.edge.agent.starter.command;

import org.apache.seatunnel.edge.agent.starter.EdgeAgentStarter;

import org.junit.jupiter.api.Test;

import static com.github.stefanbirkner.systemlambda.SystemLambda.catchSystemExit;
import static org.apache.seatunnel.edge.agent.starter.command.EdgeAgentStarterConstants.HELP_EXIT_CODE;
import static org.apache.seatunnel.edge.agent.starter.command.EdgeAgentStarterConstants.USAGE_EXIT_CODE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * A help request the Edge Agent serves exits with {@code 0}; argument errors keep the usage exit
 * code. {@code db help} is a positional subcommand rather than the {@code -h} flag, so it is
 * asserted here separately.
 */
class EdgeAgentHelpExitCodeTest {

    private static int run(String... args) throws Exception {
        return catchSystemExit(() -> EdgeAgentStarter.main(args));
    }

    @Test
    void mainLongHelpExitsZero() throws Exception {
        assertEquals(HELP_EXIT_CODE, run("--help"));
    }

    @Test
    void mainShortHelpExitsZero() throws Exception {
        assertEquals(HELP_EXIT_CODE, run("-h"));
    }

    @Test
    void dbHelpSubcommandExitsZero() throws Exception {
        assertEquals(HELP_EXIT_CODE, run("db", "help"));
    }

    @Test
    void bareDbKeepsUsageExitCode() throws Exception {
        assertEquals(USAGE_EXIT_CODE, run("db"));
    }

    @Test
    void dbHelpWithAnExtraOptionKeepsUsageExitCode() throws Exception {
        assertEquals(USAGE_EXIT_CODE, run("db", "help", "--yes"));
    }

    @Test
    void dbHelpWithExplicitDefaultLimitKeepsUsageExitCode() throws Exception {
        assertEquals(USAGE_EXIT_CODE, run("db", "help", "--limit", "20"));
    }

    @Test
    void dbHelpWithExplicitDefaultAgeKeepsUsageExitCode() throws Exception {
        assertEquals(USAGE_EXIT_CODE, run("db", "help", "--older-than-ms", "0"));
    }

    @Test
    void unknownDbSubcommandStaysNonZero() throws Exception {
        // buildCommand throws, and EdgeAgentStarter turns that into exit 1 rather than 234;
        // what matters is that it is not mistaken for a served help request
        assertNotEquals(HELP_EXIT_CODE, run("db", "no-such-command"));
    }
}
