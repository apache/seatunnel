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

import org.apache.commons.net.ftp.FTPSClient;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;

import java.io.IOException;
import java.io.InputStream;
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
    // Commons Net starts the handshake before returning the socket to the caller.
    private Socket pendingDataSocket;
    // The handshake deadline must not change the timeout for ongoing file transfers.
    private int originalTimeout;

    SecureFtpClient(boolean implicit, SSLContext context) {
        super(implicit, context);
        setEndpointCheckingEnabled(true);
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
     * Implicit FTPS negotiates TLS before Commons Net applies the greeting timeout, so bound the
     * socket read here as well.
     */
    @Override
    protected void sslNegotiation() throws IOException {
        _socket_.setSoTimeout(getDefaultTimeout());
        super.sslNegotiation();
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
                return null;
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
