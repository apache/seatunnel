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

package org.apache.seatunnel.engine.rpc.grpc;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.exception.MissingJobException;
import org.apache.seatunnel.engine.common.exception.RestoringJobException;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.TaskCommandProtocol;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcReplies;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.SSLPeerUnverifiedException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Base64;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GrpcMemberRpcTransportTest {
    @TempDir static Path directory;
    private static final MemberEndpoint LOOPBACK = new MemberEndpoint("127.0.0.1", 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final byte[] COMMAND =
            TaskCommandProtocol.encode(TaskCommandProtocol.Command.START_TASK, 12, 1, 2, 3, 0, 0);
    private static MemberRpcTransport.Credentials first;
    private static MemberRpcTransport.Credentials second;
    private static MemberRpcTransport.Credentials stranger;
    private static MemberRpcTransport.Credentials wrongHost;

    @BeforeAll
    static void createMemberIdentities() throws Exception {
        Path trustBundle = directory.resolve("members.pem");
        first = identity("first", "IP:127.0.0.1", trustBundle);
        second = identity("second", "IP:127.0.0.1", trustBundle);
        stranger = identity("stranger", "IP:127.0.0.1", trustBundle);
        wrongHost = identity("wrong-host", "DNS:other-member", trustBundle);
        Files.writeString(
                trustBundle,
                Files.readString(first.certificateChain)
                        + Files.readString(second.certificateChain)
                        + Files.readString(wrongHost.certificateChain));
    }

    @Test
    void requiresMutualTlsBeforeBinding() {
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        MemberRpcTransport.Credentials unset = new MemberRpcTransport.Credentials(null, null, null);
        IllegalArgumentException failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                provider.bind(
                                        LOOPBACK,
                                        TIMEOUT,
                                        unset,
                                        CompletableFuture::completedFuture));
        assertTrue(failure.getMessage().contains("certificate-chain"));
    }

    @Test
    void dispatchesAnEngineFrameBetweenAuthenticatedListeners() throws Exception {
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        byte[] reply = {4, 2};
        try (MemberRpcTransport a =
                        provider.bind(
                                LOOPBACK, TIMEOUT, first, CompletableFuture::completedFuture);
                MemberRpcTransport b =
                        provider.bind(
                                LOOPBACK,
                                TIMEOUT,
                                second,
                                frame -> {
                                    assertEquals(
                                            TaskCommandProtocol.Command.START_TASK,
                                            TaskCommandProtocol.decode(frame).command);
                                    return CompletableFuture.completedFuture(reply);
                                })) {
            assertArrayEquals(reply, a.request(endpoint(b), COMMAND).get(10, TimeUnit.SECONDS));
            assertArrayEquals(COMMAND, b.request(endpoint(a), COMMAND).get(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void roundTripsLargeDeploymentPayloadsInBothDirections() throws Exception {
        // A connector archive or task restore state may already exceed 64 MiB in 3.1.
        byte[] payload = new byte[65 * 1024 * 1024];
        new Random(42).nextBytes(payload);
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        Duration timeout = Duration.ofMinutes(1);
        try (MemberRpcTransport sender =
                        provider.bind(
                                LOOPBACK, timeout, first, CompletableFuture::completedFuture);
                MemberRpcTransport receiver =
                        provider.bind(
                                LOOPBACK,
                                timeout,
                                second,
                                request ->
                                        MemberRpcReplies.receive(
                                                CompletableFuture::completedFuture, request))) {
            byte[] reply =
                    MemberRpcReplies.client(sender)
                            .request(endpoint(receiver), payload)
                            .get(90, TimeUnit.SECONDS);
            assertArrayEquals(payload, reply);
        }
    }

    @Test
    void preservesEngineOutcomesAcrossGrpc() throws Exception {
        MemberRpcTransport.Handler handler =
                request -> {
                    if (request[0] == 0) {
                        throw new MissingJobException("job");
                    }
                    return CompletableFuture.failedFuture(new RestoringJobException("replay"));
                };
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        try (MemberRpcTransport a =
                        provider.bind(
                                LOOPBACK,
                                TIMEOUT,
                                first,
                                frame -> MemberRpcReplies.receive(handler, frame));
                MemberRpcTransport b =
                        provider.bind(
                                LOOPBACK, TIMEOUT, second, CompletableFuture::completedFuture)) {
            assertArrayEquals(
                    new byte[] {'Z', 'R', 'P', 'L', 0, 1, 0, 3, 'j', 'o', 'b'},
                    b.request(endpoint(a), new byte[] {0}).get(10, TimeUnit.SECONDS));
            MemberRpcTransport client = MemberRpcReplies.client(b);
            assertTrue(
                    assertThrows(
                                            ExecutionException.class,
                                            () ->
                                                    client.request(endpoint(a), new byte[] {0})
                                                            .get(10, TimeUnit.SECONDS))
                                    .getCause()
                            instanceof MissingJobException);
            Throwable restoring =
                    assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            client.request(endpoint(a), new byte[] {1})
                                                    .get(10, TimeUnit.SECONDS))
                            .getCause();
            assertTrue(restoring instanceof RestoringJobException);
            assertEquals("replay", restoring.getMessage());
        }
    }

    @Test
    void authorizesOnlyTheElectedMembersCertificateEvenForTwoLocalListeners() throws Exception {
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        AtomicReference<String> expected = new AtomicReference<>();
        MemberRpcTransport.Handler guarded =
                frame -> {
                    MemberRpcCaller.require(LOOPBACK, expected.get());
                    return CompletableFuture.completedFuture(frame);
                };
        try (MemberRpcTransport a =
                        provider.bind(
                                LOOPBACK,
                                TIMEOUT,
                                first,
                                frame -> MemberRpcReplies.receive(guarded, frame));
                MemberRpcTransport b =
                        provider.bind(
                                LOOPBACK, TIMEOUT, second, CompletableFuture::completedFuture)) {
            expected.set(b.localCertificateFingerprint());
            assertArrayEquals(
                    COMMAND,
                    MemberRpcReplies.client(b)
                            .request(endpoint(a), COMMAND)
                            .get(10, TimeUnit.SECONDS));
            Throwable unrelated =
                    assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            MemberRpcReplies.client(a)
                                                    .request(endpoint(a), COMMAND)
                                                    .get(10, TimeUnit.SECONDS))
                            .getCause();
            assertTrue(unrelated instanceof SecurityException);
            expected.set(null);
            Throwable ambiguous =
                    assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            MemberRpcReplies.client(b)
                                                    .request(endpoint(a), COMMAND)
                                                    .get(10, TimeUnit.SECONDS))
                            .getCause();
            assertTrue(ambiguous instanceof SecurityException);
            assertThrows(
                    SecurityException.class,
                    () -> MemberRpcCaller.require(LOOPBACK, b.localCertificateFingerprint()));
        }
    }

    @Test
    void rejectsUntrustedPeersAndHostNameMismatchesBeforeDispatch() throws Exception {
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        AtomicInteger dispatched = new AtomicInteger();
        try (MemberRpcTransport a =
                        provider.bind(
                                LOOPBACK,
                                TIMEOUT,
                                first,
                                frame -> {
                                    dispatched.incrementAndGet();
                                    return CompletableFuture.completedFuture(frame);
                                });
                MemberRpcTransport b =
                        provider.bind(
                                LOOPBACK, TIMEOUT, stranger, CompletableFuture::completedFuture);
                MemberRpcTransport c =
                        provider.bind(
                                LOOPBACK,
                                TIMEOUT,
                                wrongHost,
                                frame -> {
                                    dispatched.incrementAndGet();
                                    return CompletableFuture.completedFuture(frame);
                                })) {
            assertTransportFailure(b.request(endpoint(a), COMMAND));
            // Both peers trust the certificates and the listener is reachable on this IP.
            Throwable hostname = assertTransportFailure(a.request(endpoint(c), COMMAND));
            while (hostname != null && !(hostname instanceof SSLPeerUnverifiedException)) {
                hostname = hostname.getCause();
            }
            assertTrue(hostname instanceof SSLPeerUnverifiedException);
            assertEquals(0, dispatched.get());
        }
    }

    @Test
    void boundsPendingCallsAndRejectsCallsAfterClose() throws Exception {
        MemberRpcTransport.Provider provider = MemberRpcTransport.load("grpc");
        CompletableFuture<Void> accepted = new CompletableFuture<>();
        MemberRpcTransport a =
                provider.bind(
                        LOOPBACK,
                        Duration.ofSeconds(3),
                        first,
                        unused -> {
                            accepted.complete(null);
                            return new CompletableFuture<>();
                        });
        MemberEndpoint destination = endpoint(a);
        try {
            CompletableFuture<byte[]> response = a.request(destination, COMMAND);
            accepted.get(10, TimeUnit.SECONDS);
            assertTrue(assertTransportFailure(response).getMessage().contains("DEADLINE_EXCEEDED"));
        } finally {
            a.close();
        }
        assertTransportFailure(a.request(destination, COMMAND));
        a.close();
    }

    private static MemberEndpoint endpoint(MemberRpcTransport transport) {
        return new MemberEndpoint("127.0.0.1", transport.localPort());
    }

    private static Throwable assertTransportFailure(CompletableFuture<byte[]> result) {
        ExecutionException exception =
                assertThrows(ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS));
        assertTrue(exception.getCause() instanceof IOException, exception.toString());
        return exception.getCause();
    }

    private static MemberRpcTransport.Credentials identity(
            String name, String subjectAltName, Path trustBundle) throws Exception {
        String password = "test-password";
        Path store = directory.resolve(name + ".p12");
        Path keytool =
                Paths.get(
                        System.getProperty("java.home"),
                        "bin",
                        System.getProperty("os.name").startsWith("Windows")
                                ? "keytool.exe"
                                : "keytool");
        Process process =
                new ProcessBuilder(
                                keytool.toString(),
                                "-genkeypair",
                                "-alias",
                                name,
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-dname",
                                "CN=" + name,
                                "-ext",
                                "SAN=" + subjectAltName,
                                "-ext",
                                "EKU=serverAuth,clientAuth",
                                "-validity",
                                "2",
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                password)
                        .redirectErrorStream(true)
                        .start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS));
            assertEquals(
                    0,
                    process.exitValue(),
                    new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
        } finally {
            process.destroyForcibly();
        }
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, password.toCharArray());
        }
        Path certificate = directory.resolve(name + ".crt");
        writePem(certificate, "CERTIFICATE", keys.getCertificate(name).getEncoded());
        Path privateKey = directory.resolve(name + ".key");
        writePem(privateKey, "PRIVATE KEY", keys.getKey(name, password.toCharArray()).getEncoded());
        return new MemberRpcTransport.Credentials(certificate, privateKey, trustBundle);
    }

    private static void writePem(Path path, String label, byte[] body) throws IOException {
        Files.writeString(
                path,
                "-----BEGIN "
                        + label
                        + "-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(body)
                        + "\n-----END "
                        + label
                        + "-----\n",
                StandardCharsets.US_ASCII);
    }
}
