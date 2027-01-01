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

package org.apache.seatunnel.connectors.seatunnel.file.ftp.system;

import org.apache.commons.net.ftp.FTPCommand;
import org.apache.commons.net.ftp.FTPSClient;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;

/**
 * Enforces server identity on both the control connection and passive data transfers, even when the
 * server supplies an IP address.
 */
final class SecureFtpClient extends FTPSClient {
    // Some Hadoop distributions use Commons Net 3.1, which layers TLS using only the IP.
    private final String serverName;
    private final SSLContext context;
    // Commons Net starts the handshake before returning the socket to the caller.
    private Socket pendingDataSocket;
    // The handshake deadline must not change the timeout for ongoing file transfers.
    private int originalTimeout;

    SecureFtpClient(boolean implicit, SSLContext context, String serverName) {
        super(implicit, context);
        this.serverName = serverName;
        this.context = context;
    }

    /**
     * Use the JVM trust roots unless this filesystem has a private trust bundle. Commons Net
     * defaults do not validate the full certificate chain.
     */
    static SSLContext createContext(String caPath) throws IOException {
        try {
            KeyStore roots = null;
            if (caPath != null) {
                roots = KeyStore.getInstance(KeyStore.getDefaultType());
                roots.load(null, null);
                try (InputStream input = Files.newInputStream(Paths.get(caPath))) {
                    for (Certificate certificate :
                            CertificateFactory.getInstance("X.509").generateCertificates(input)) {
                        roots.setCertificateEntry("ca-" + roots.size(), certificate);
                    }
                }
                if (roots.size() == 0) {
                    throw new IOException("No certificates in ftps_ca_cert_path");
                }
            }
            TrustManagerFactory trust =
                    TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trust.init(roots);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(null, trust.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException("Cannot initialize FTPS trust, check ftps_ca_cert_path", e);
        }
    }

    /**
     * Use JSSE endpoint identification before sending credentials. Commons Net 3.1 lacks the
     * endpoint checking API and does not pass the configured DNS name to its TLS socket. Implicit
     * TLS also needs a timeout before the server greeting.
     */
    @Override
    protected void sslNegotiation() throws IOException {
        SSLSocket socket =
                (SSLSocket)
                        context.getSocketFactory()
                                .createSocket(_socket_, serverName, _socket_.getPort(), true);
        _socket_ = socket;
        socket.setSoTimeout(getDefaultTimeout());
        SSLParameters parameters = socket.getSSLParameters();
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        socket.setSSLParameters(parameters);
        socket.startHandshake();
        _controlInput_ =
                new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), getControlEncoding()));
        _controlOutput_ =
                new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), getControlEncoding()));
    }

    /**
     * Older Commons Net versions dispatch LIST, RETR and STOR by command number. Route them through
     * the same peer checks without starting a second handshake in the legacy overload.
     */
    @Override
    protected Socket _openDataConnection_(int command, String argument) throws IOException {
        return _openDataConnection_(FTPCommand.getCommand(command), argument);
    }

    /**
     * Retain the socket until the TLS handshake completes so failures can release it before the
     * caller takes ownership.
     */
    @Override
    protected void _prepareDataSocket_(Socket socket) throws IOException {
        pendingDataSocket = socket;
        if (socket != null) {
            originalTimeout = socket.getSoTimeout();
            socket.setSoTimeout(getDefaultTimeout());
        }
    }

    /**
     * PASV connects by address. Bind the data peer to the hostname-verified control certificate.
     */
    @Override
    protected Socket _openDataConnection_(String command, String argument) throws IOException {
        try {
            Socket data = super._openDataConnection_(command, argument);
            if (data == null) {
                // A missing parent directory is expected during recursive creation. The
                // filesystem checks the LIST reply and verifies whether the parent exists.
                if ("LIST".equals(command) && getReplyCode() == 550) {
                    return null;
                }
                throw new IOException(
                        "FTPS " + command + " rejected, reply code " + getReplyCode());
            }
            if (pendingDataSocket == null) {
                // Commons Net 3.1 inherits the String overload from FTPClient. PROT P already
                // installed the TLS socket factory, but no handshake has run on this path.
                _prepareDataSocket_(data);
                if (data instanceof SSLSocket) {
                    ((SSLSocket) data).startHandshake();
                }
            }
            if (!(data instanceof SSLSocket)
                    || !((SSLSocket) _socket_)
                            .getSession()
                            .getPeerCertificates()[0]
                            .equals(((SSLSocket) data).getSession().getPeerCertificates()[0])) {
                throw new SSLHandshakeException("FTPS data and control certificates do not match");
            }
            data.setSoTimeout(originalTimeout);
            return data;
        } catch (IOException | RuntimeException failure) {
            if (pendingDataSocket != null) {
                try {
                    pendingDataSocket.close();
                } catch (IOException closeError) {
                    failure.addSuppressed(closeError);
                }
            }
            try {
                disconnect();
            } catch (IOException closeError) {
                failure.addSuppressed(closeError);
            }
            throw failure;
        } finally {
            pendingDataSocket = null;
        }
    }
}
