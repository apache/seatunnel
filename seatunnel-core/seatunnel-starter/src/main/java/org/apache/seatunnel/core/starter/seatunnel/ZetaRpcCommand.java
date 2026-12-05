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

import org.apache.seatunnel.engine.protocol.ZetaJobProtocol;
import org.apache.seatunnel.engine.rpc.ZetaRpcClient;

import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.PasswordAuthentication;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;

/** Read-only queries and explicit job mutations using the engine-owned RPC transport. */
final class ZetaRpcCommand {

    private static final String USAGE =
            "seatunnel.sh rpc <endpoint> status <jobId> | "
                    + "submit <jobId> <config.json> | cancel <jobId> [--force]";

    private ZetaRpcCommand() {}

    static void run(String[] args) throws IOException {
        if (args.length == 1 && ("-h".equals(args[0]) || "--help".equals(args[0]))) {
            System.out.println(USAGE);
            return;
        }
        if (args.length < 3) {
            throw new IllegalArgumentException(USAGE);
        }
        URI endpoint = URI.create(args[0]);
        long jobId = Long.parseLong(args[2]);
        ZetaRpcClient client = new ZetaRpcClient(endpoint, Duration.ofSeconds(30), credentials());
        switch (args[1]) {
            case "status":
                if (args.length != 3) {
                    throw new IllegalArgumentException(USAGE);
                }
                System.out.println(client.getJobStatus(jobId));
                return;
            case "submit":
                if (args.length != 4) {
                    throw new IllegalArgumentException(USAGE);
                }
                try (InputStream input = Files.newInputStream(Paths.get(args[3]))) {
                    client.submitJob(jobId, input.readNBytes(ZetaJobProtocol.MAX_CONFIG_BYTES + 1));
                }
                break;
            case "cancel":
                boolean force = args.length == 4 && "--force".equals(args[3]);
                if (!force && args.length != 3) {
                    throw new IllegalArgumentException(USAGE);
                }
                client.cancelJob(jobId, force);
                break;
            default:
                throw new IllegalArgumentException(USAGE);
        }
        System.out.println(jobId);
    }

    private static Authenticator credentials() {
        String user = System.getenv("SEATUNNEL_RPC_USERNAME");
        String password = System.getenv("SEATUNNEL_RPC_PASSWORD");
        if (user == null && password == null) {
            return null;
        }
        if (user == null || password == null) {
            throw new IllegalArgumentException(
                    "Set both SEATUNNEL_RPC_USERNAME and SEATUNNEL_RPC_PASSWORD for HTTP authentication");
        }
        return new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return getRequestorType() == RequestorType.SERVER
                        ? new PasswordAuthentication(user, password.toCharArray())
                        : null;
            }
        };
    }
}
