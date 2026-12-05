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

package org.apache.seatunnel.engine.e2e.k8s;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Isolated Lease and ServiceAccounts in the real Kubernetes API used by the engine E2E job. */
final class LeaseTestNamespace implements AutoCloseable {
    static final String LEASE = "engine-coordinator";
    final String name = "seatunnel-lease-" + UUID.randomUUID();
    private final Path directory;
    private final ObjectMapper mapper = new ObjectMapper();

    LeaseTestNamespace(Path directory) throws Exception {
        this.directory = directory;
        kubectl("create", "namespace", name);
        try {
            kubectl(
                    "create",
                    "role",
                    "observer",
                    "--verb=get",
                    "--resource=leases.coordination.k8s.io");
            kubectl(
                    "create",
                    "role",
                    "candidate",
                    "--verb=get,create,update",
                    "--resource=leases.coordination.k8s.io");
        } catch (Exception failure) {
            close();
            throw failure;
        }
    }

    Path account(String account) throws Exception {
        kubectl("create", "serviceaccount", account);
        kubectl(
                "create",
                "rolebinding",
                "observe-" + account,
                "--role=observer",
                "--serviceaccount=" + name + ":" + account);
        String token = kubectl("create", "token", account, "--duration=1h");
        ObjectNode config =
                (ObjectNode)
                        mapper.readTree(
                                kubectl(
                                        "config",
                                        "view",
                                        "--minify",
                                        "--flatten",
                                        "--raw",
                                        "-o",
                                        "json"));
        config.putArray("users")
                .addObject()
                .put("name", account)
                .putObject("user")
                .put("token", token);
        ((ObjectNode) config.path("contexts").get(0).path("context")).put("user", account);
        Path file = Files.createTempFile(directory, account + "-", ".kubeconfig");
        Files.writeString(file, mapper.writeValueAsString(config));
        return file;
    }

    void allowElection(String account) throws Exception {
        kubectl(
                "create",
                "rolebinding",
                "elect-" + account,
                "--role=candidate",
                "--serviceaccount=" + name + ":" + account);
    }

    void stopRenewals(String account) throws Exception {
        kubectl("delete", "rolebinding", "elect-" + account);
    }

    String leasePort() throws Exception {
        String json = kubectl("get", "lease", LEASE, "-o", "json");
        return mapper.readTree(json)
                .path("metadata")
                .path("annotations")
                .path("seatunnel.apache.org/coordinator-port")
                .asText();
    }

    private String kubectl(String... args) throws Exception {
        List<String> command =
                new ArrayList<>(Arrays.asList("kubectl", "--request-timeout=15s", "-n", name));
        command.addAll(Arrays.asList(args));
        // Redirect to files so a large flattened kubeconfig cannot fill a child process pipe.
        Path output = Files.createTempFile(directory, "kubectl-", ".out");
        Path error = Files.createTempFile(directory, "kubectl-", ".err");
        try {
            Process process =
                    new ProcessBuilder(command)
                            .redirectOutput(output.toFile())
                            .redirectError(error.toFile())
                            .start();
            try {
                if (!process.waitFor(25, TimeUnit.SECONDS) || process.exitValue() != 0) {
                    throw new IOException(
                            "kubectl "
                                    + args[0]
                                    + " failed in "
                                    + name
                                    + ": "
                                    + Files.readString(error));
                }
                return Files.readString(output, StandardCharsets.UTF_8).trim();
            } finally {
                process.destroyForcibly();
            }
        } finally {
            Files.deleteIfExists(output);
            Files.deleteIfExists(error);
        }
    }

    @Override
    public void close() throws Exception {
        kubectl("delete", "namespace", name, "--ignore-not-found", "--wait=false");
    }
}
