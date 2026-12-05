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

public class EdgeAgentStarterConstants {

    public static final int USAGE_EXIT_CODE = 234;

    /**
     * Exit code for a help request that was served successfully, kept apart from {@link
     * #USAGE_EXIT_CODE} so wrappers and CI can tell help from an argument error.
     */
    public static final int HELP_EXIT_CODE = 0;

    public static final String PROGRAM_NAME = "seatunnel-edge-agent";

    public static final String PROGRAM_NAME_DB = "seatunnel-edge-agent db";
}
