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

package org.apache.seatunnel.connectors.seatunnel.file.ftp.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.system.FtpConnectionMode;

import static org.apache.seatunnel.connectors.seatunnel.file.ftp.system.FtpConnectionMode.ACTIVE_LOCAL;

public class FtpFileBaseOptions extends FileBaseOptions {
    /**
     * Selects when TLS starts on the control connection. NONE keeps the existing plain FTP
     * behavior.
     */
    public enum FtpsMode {
        NONE,
        EXPLICIT,
        IMPLICIT
    }

    // Encryption is opt-in so existing active and passive FTP jobs keep their wire protocol.
    public static final Option<FtpsMode> FTPS_MODE =
            Options.key("ftps_mode")
                    .enumType(FtpsMode.class)
                    .defaultValue(FtpsMode.NONE)
                    .withDescription(
                            "Use plain FTP, upgrade with AUTH TLS (EXPLICIT), or start TLS immediately (IMPLICIT)");
    // The path belongs to the connector process, not to the remote FTP filesystem.
    public static final Option<String> FTPS_CA_CERT_PATH =
            Options.key("ftps_ca_cert_path")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Local PEM trust bundle for FTPS instead of the JVM trust store");
    public static final Option<String> FTP_PASSWORD =
            Options.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("FTP server password");
    public static final Option<String> FTP_USERNAME =
            Options.key("user")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("FTP server username");
    public static final Option<String> FTP_HOST =
            Options.key("host").stringType().noDefaultValue().withDescription("FTP server host");
    public static final Option<Integer> FTP_PORT =
            Options.key("port").intType().noDefaultValue().withDescription("FTP server port");
    public static final Option<FtpConnectionMode> FTP_CONNECTION_MODE =
            Options.key("connection_mode")
                    .enumType(FtpConnectionMode.class)
                    .defaultValue(ACTIVE_LOCAL)
                    .withDescription("FTP server connection mode ");
    public static final Option<Boolean> FTP_REMOTE_VERIFICATION_ENABLED =
            Options.key("remote_verification_enabled")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether to enable remote host verification for FTP data channels (enabled by default)");
    public static final Option<String> FTP_CONTROL_ENCODING =
            Options.key("control_encoding")
                    .stringType()
                    .defaultValue("UTF-8")
                    .withDescription(
                            "Character encoding for FTP control connection. Use UTF-8 to support special characters in file paths");
    public static final Option<Integer> FTP_CONTROL_TIMEOUT =
            Options.key("control_timeout")
                    .intType()
                    .defaultValue(60_000)
                    .withDescription(
                            "Timeout in milliseconds for reading a reply from the FTP server on the control connection. "
                                    + "A value of 0 waits indefinitely. Defaults to 60000 ms");
}
