/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.seatunnel.connectors.seatunnel.discourse;

import org.apache.commons.codec.binary.Base64;
import org.apache.http.Header;
import org.apache.http.HttpClientConnection;
import org.apache.http.HttpEntity;
import org.apache.http.HttpException;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.StatusLine;
import org.apache.http.auth.AuthSchemeProvider;
import org.apache.http.auth.AuthenticationException;
import org.apache.http.auth.Credentials;
import org.apache.http.auth.InvalidCredentialsException;
import org.apache.http.client.config.AuthSchemes;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.config.ConnectionConfig;
import org.apache.http.config.MessageConstraints;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.routing.HttpRoute;
import org.apache.http.entity.HttpEntityWrapper;
import org.apache.http.impl.auth.BasicSchemeFactory;
import org.apache.http.impl.auth.DigestSchemeFactory;
import org.apache.http.impl.auth.KerberosScheme;
import org.apache.http.impl.auth.NTLMSchemeFactory;
import org.apache.http.impl.auth.SPNegoScheme;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.DefaultManagedHttpClientConnection;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.impl.conn.SystemDefaultRoutePlanner;
import org.apache.http.message.BasicStatusLine;
import org.apache.http.message.BufferedHeader;
import org.apache.http.protocol.HttpContext;
import org.apache.http.protocol.HttpRequestExecutor;
import org.apache.http.util.Args;
import org.apache.http.util.CharArrayBuffer;

import org.ietf.jgss.GSSException;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ProxySelector;
import java.net.UnknownHostException;

/**
 * Preserves the Discourse client's native transport policies while admitting proxy error bodies and
 * keeping private upstream diagnostics outside native logging. Cookie management and auth caching
 * remain disabled; the default credential provider remains empty, with no system-property TLS or
 * credential policy. GSS cryptography delegates to the native protected generators.
 */
final class DiscourseHttpClient {
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int SOCKET_TIMEOUT_MS = 30_000;
    private static final int MAX_PROXY_RESPONSE_BYTES = 2 * 1024 * 1024;

    private DiscourseHttpClient() {}

    static CloseableHttpClient create() {
        return create(ProxySelector.getDefault());
    }

    /*
     * Tests supply an owned selector to exercise the real native proxy route without changing JVM
     * defaults. Production still captures exactly the same default selector as the original client.
     */
    static CloseableHttpClient create(ProxySelector selector) {
        PoolingHttpClientConnectionManager connections =
                new PoolingHttpClientConnectionManager(
                        (route, config) ->
                                new DefaultManagedHttpClientConnection(
                                        "discourse-source",
                                        config.getBufferSize(),
                                        config.getFragmentSizeHint(),
                                        null,
                                        null,
                                        config.getMessageConstraints(),
                                        null,
                                        null,
                                        null,
                                        null));
        connections.setDefaultConnectionConfig(
                ConnectionConfig.custom()
                        .setMessageConstraints(
                                MessageConstraints.custom()
                                        .setMaxHeaderCount(100)
                                        .setMaxLineLength(16 * 1024)
                                        .build())
                        .build());
        return HttpClients.custom()
                .setConnectionManager(connections)
                .setDefaultRequestConfig(
                        RequestConfig.custom()
                                .setConnectTimeout(CONNECT_TIMEOUT_MS)
                                .setConnectionRequestTimeout(CONNECT_TIMEOUT_MS)
                                .setSocketTimeout(SOCKET_TIMEOUT_MS)
                                .build())
                .disableRedirectHandling()
                .disableAutomaticRetries()
                .disableCookieManagement()
                .disableAuthCaching()
                .setRoutePlanner(new SystemDefaultRoutePlanner(selector))
                .setRequestExecutor(new QuietRequestExecutor())
                .setDefaultAuthSchemeRegistry(
                        RegistryBuilder.<AuthSchemeProvider>create()
                                .register(AuthSchemes.BASIC, new BasicSchemeFactory())
                                .register(AuthSchemes.DIGEST, new DigestSchemeFactory())
                                .register(AuthSchemes.NTLM, new NTLMSchemeFactory())
                                .register(AuthSchemes.SPNEGO, context -> new QuietSpnego())
                                .register(AuthSchemes.KERBEROS, context -> new QuietKerberos())
                                .build())
                .build();
    }

    private static void shutdown(HttpClientConnection connection) {
        try {
            connection.shutdown();
        } catch (IOException ignored) {
            // A failed connection is already discarded; never retain its upstream diagnostics.
        }
    }

    /**
     * Retains the native SPNEGO generator and defaults. Only the token-logging envelope is
     * replaced; the protected generator also provides a deterministic outer-protocol regression
     * seam.
     */
    static class QuietSpnego extends SPNegoScheme {
        private final GssExchange exchange = new GssExchange(this::generateToken);

        @Override
        protected void parseChallenge(CharArrayBuffer buffer, int begin, int end) {
            exchange.receive(buffer.substringTrimmed(begin, end));
        }

        @Override
        public Header authenticate(
                Credentials credentials, HttpRequest request, HttpContext context)
                throws AuthenticationException {
            return exchange.authenticate(credentials, request, context, isProxy());
        }

        @Override
        public boolean isComplete() {
            return exchange.complete();
        }
    }

    /**
     * Retains the native Kerberos generator/OID and default canonical host behavior. Its native
     * envelope also sends Negotiate headers, so the quiet envelope preserves that wire contract.
     */
    static class QuietKerberos extends KerberosScheme {
        private final GssExchange exchange = new GssExchange(this::generateToken);

        @Override
        protected void parseChallenge(CharArrayBuffer buffer, int begin, int end) {
            exchange.receive(buffer.substringTrimmed(begin, end));
        }

        @Override
        public Header authenticate(
                Credentials credentials, HttpRequest request, HttpContext context)
                throws AuthenticationException {
            return exchange.authenticate(credentials, request, context, isProxy());
        }

        @Override
        public boolean isComplete() {
            return exchange.complete();
        }
    }

    /**
     * Calls the existing scheme's protected native generator; this boundary never replaces JDK GSS
     * negotiation, credentials or cryptography with a connector implementation.
     */
    @FunctionalInterface
    private interface TokenGenerator {
        byte[] generate(byte[] challenge, String server, Credentials credentials)
                throws GSSException;
    }

    /**
     * Mirrors the four states of the pinned native GSS envelope, with no token/exception logging.
     * Terminal and repeated-challenge behavior remain the native one-attempt behavior.
     */
    private enum GssPhase {
        UNINITIATED,
        CHALLENGE_RECEIVED,
        TOKEN_GENERATED,
        FAILED
    }

    /**
     * Owns only challenge/header state and default host selection around native token generation.
     * The fields are private to one scheme instance and never become connector checkpoint state.
     */
    private static final class GssExchange {
        private final TokenGenerator generator;
        private final Base64 base64 = new Base64(0);
        // One native scheme owns this phase; a second challenge ends its single attempt.
        private GssPhase phase = GssPhase.UNINITIATED;
        // Retained only by this scheme: the incoming challenge becomes the generated token.
        private byte[] token;

        private GssExchange(TokenGenerator generator) {
            this.generator = generator;
        }

        /**
         * Retains native Base64/default-charset decoding and the one-attempt challenge transition.
         * Repeated challenges mark this scheme failed rather than restarting negotiation.
         */
        private void receive(String challenge) {
            if (phase == GssPhase.UNINITIATED) {
                token = Base64.decodeBase64(challenge.getBytes());
                phase = GssPhase.CHALLENGE_RECEIVED;
            } else {
                phase = GssPhase.FAILED;
            }
        }

        private boolean complete() {
            return phase == GssPhase.TOKEN_GENERATED || phase == GssPhase.FAILED;
        }

        /**
         * Selects the native default canonical target/proxy host without a port, then delegates
         * token generation. Both schemes retain Negotiate headers and native failure subclasses;
         * completed calls reuse this scheme's token without logging upstream values.
         */
        private Header authenticate(
                Credentials credentials, HttpRequest request, HttpContext context, boolean proxy)
                throws AuthenticationException {
            Args.notNull(request, "HTTP request");
            if (phase == GssPhase.UNINITIATED || phase == GssPhase.FAILED) {
                throw new AuthenticationException("Discourse GSS authentication is not active");
            }
            if (phase == GssPhase.CHALLENGE_RECEIVED) {
                try {
                    HttpRoute route =
                            (HttpRoute) context.getAttribute(HttpClientContext.HTTP_ROUTE);
                    if (route == null) {
                        throw new AuthenticationException("Connection route is not available");
                    }
                    HttpHost host =
                            proxy && route.getProxyHost() != null
                                    ? route.getProxyHost()
                                    : route.getTargetHost();
                    String server = host.getHostName();
                    try {
                        InetAddress address = InetAddress.getByName(server);
                        String canonical = address.getCanonicalHostName();
                        if (!address.getHostAddress().contentEquals(canonical)) {
                            server = canonical;
                        }
                    } catch (UnknownHostException ignored) {
                        // Preserve the native default canonical-host fallback and stripped port.
                    }
                    token = generator.generate(token, server, credentials);
                    phase = GssPhase.TOKEN_GENERATED;
                } catch (GSSException e) {
                    phase = GssPhase.FAILED;
                    int major = e.getMajor();
                    if (major == GSSException.DEFECTIVE_CREDENTIAL
                            || major == GSSException.CREDENTIALS_EXPIRED
                            || major == GSSException.NO_CRED) {
                        throw new InvalidCredentialsException(
                                "Discourse GSS credentials were rejected");
                    }
                    throw new AuthenticationException("Discourse GSS authentication failed");
                }
            }
            CharArrayBuffer header = new CharArrayBuffer(32);
            header.append(proxy ? "Proxy-Authorization" : "Authorization");
            header.append(": Negotiate ");
            header.append(new String(base64.encode(token)));
            return new BufferedHeader(header);
        }
    }

    /**
     * Delegates native request/continue handling, sanitizing only reason text and admitting proxy
     * refusal bytes before MainClientExec can buffer or consume them without the reader's cap.
     */
    private static final class QuietRequestExecutor extends HttpRequestExecutor {
        private QuietRequestExecutor() {
            super();
        }

        @Override
        public HttpResponse execute(
                HttpRequest request, HttpClientConnection connection, HttpContext context)
                throws IOException, HttpException {
            HttpResponse response = super.execute(request, connection, context);
            StatusLine status = response.getStatusLine();
            response.setStatusLine(
                    new BasicStatusLine(
                            status.getProtocolVersion(),
                            status.getStatusCode(),
                            "Discourse HTTP response"));
            if ("CONNECT".equalsIgnoreCase(request.getRequestLine().getMethod())
                    && status.getStatusCode() > 299
                    && response.getEntity() != null) {
                if (response.getEntity().getContentLength() > MAX_PROXY_RESPONSE_BYTES) {
                    shutdown(connection);
                    throw new ProxyBodyLimitException();
                }
                response.setEntity(new TunnelEntity(response.getEntity(), connection));
            }
            return response;
        }
    }

    /**
     * Identifies a connector-owned fixed proxy-body admission failure without retaining any
     * upstream data, cause or suppressed exception in the diagnostic.
     */
    static final class ProxyBodyLimitException extends IOException {
        private static final long serialVersionUID = 1L;

        private ProxyBodyLimitException() {
            super("Discourse proxy response exceeds the 2 MiB limit");
        }
    }

    /**
     * Bounds native proxy refusal buffering and 407 body consumption, including close/drain and
     * writeTo paths. All content views share one byte counter owned by the HTTP execution thread.
     */
    private static final class TunnelEntity extends HttpEntityWrapper {
        private final HttpClientConnection connection;
        private long consumed;
        private boolean exceeded;

        private TunnelEntity(HttpEntity entity, HttpClientConnection connection) {
            super(entity);
            this.connection = connection;
        }

        @Override
        public InputStream getContent() throws IOException {
            return new FilterInputStream(wrappedEntity.getContent()) {
                @Override
                public int read() throws IOException {
                    ensureBudget();
                    int value = in.read();
                    if (value >= 0) {
                        admit(1);
                    }
                    return value;
                }

                @Override
                public int read(byte[] bytes) throws IOException {
                    return read(bytes, 0, bytes.length);
                }

                @Override
                public int read(byte[] bytes, int offset, int length) throws IOException {
                    if (length == 0) {
                        return 0;
                    }
                    ensureBudget();
                    int permitted = (int) Math.min(length, MAX_PROXY_RESPONSE_BYTES - consumed + 1);
                    int count = in.read(bytes, offset, permitted);
                    if (count > 0) {
                        admit(count);
                    }
                    return count;
                }

                @Override
                public long skip(long count) throws IOException {
                    byte[] buffer = new byte[8192];
                    long skipped = 0;
                    while (skipped < count) {
                        int read = read(buffer, 0, (int) Math.min(buffer.length, count - skipped));
                        if (read < 0) {
                            break;
                        }
                        skipped += read;
                    }
                    return skipped;
                }

                @Override
                public void close() throws IOException {
                    IOException failure = null;
                    try {
                        if (!exceeded) {
                            byte[] buffer = new byte[8192];
                            while (read(buffer) >= 0) {
                                // Drain through this same budget, never beneath the wrapper.
                            }
                        }
                    } catch (IOException e) {
                        shutdown(connection);
                        failure = e;
                    } finally {
                        if (exceeded) {
                            shutdown(connection);
                        }
                        try {
                            in.close();
                        } catch (IOException e) {
                            if (!exceeded && failure == null) {
                                failure =
                                        new IOException(
                                                "Discourse proxy response could not be closed");
                            }
                        }
                    }
                    if (failure != null) {
                        throw failure;
                    }
                }
            };
        }

        @Override
        public void writeTo(OutputStream output) throws IOException {
            Args.notNull(output, "Output stream");
            try (InputStream input = getContent()) {
                byte[] buffer = new byte[8192];
                int count;
                while ((count = input.read(buffer)) >= 0) {
                    output.write(buffer, 0, count);
                }
            }
        }

        private void ensureBudget() throws IOException {
            if (exceeded) {
                throw new ProxyBodyLimitException();
            }
        }

        private void admit(int count) throws IOException {
            consumed += count;
            if (consumed > MAX_PROXY_RESPONSE_BYTES) {
                exceeded = true;
                shutdown(connection);
                throw new ProxyBodyLimitException();
            }
        }
    }
}
