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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.system.FtpConnectionMode;

import java.util.HashMap;
import java.util.Optional;

public class FtpConf extends HadoopConf {
    // Keep the FTP URI scheme for existing file operations. Only these filesystem settings select
    // TLS.
    public static final String FTPS_MODE = "fs.ftp.ftps.mode";
    public static final String FTPS_CA_CERT_PATH = "fs.ftp.ftps.ca.cert.path";
    private static final String HDFS_IMPL =
            "org.apache.seatunnel.connectors.seatunnel.file.ftp.system.SeaTunnelFTPFileSystem";
    private static final String SCHEMA = "ftp";

    public FtpConf(String hdfsNameKey) {
        super(hdfsNameKey);
    }

    @Override
    public String getFsHdfsImpl() {
        return HDFS_IMPL;
    }

    @Override
    public String getSchema() {
        return SCHEMA;
    }

    /**
     * Propagate the same trust settings to readers, writers and committers and reject unsafe
     * combinations before connecting.
     */
    public static HadoopConf buildWithConfig(ReadonlyConfig config) {
        String host = config.get(FtpFileBaseOptions.FTP_HOST);
        int port = config.get(FtpFileBaseOptions.FTP_PORT);
        String defaultFS = String.format("ftp://%s:%s", host, port);
        HadoopConf hadoopConf = new FtpConf(defaultFS);
        HashMap<String, String> ftpOptions = new HashMap<>();
        ftpOptions.put("fs.ftp.user." + host, config.get(FtpFileBaseOptions.FTP_USERNAME));
        ftpOptions.put("fs.ftp.password." + host, config.get(FtpFileBaseOptions.FTP_PASSWORD));
        Optional<FtpConnectionMode> optional =
                config.getOptional(FtpFileBaseOptions.FTP_CONNECTION_MODE);
        if (optional.isPresent()) {
            ftpOptions.put(
                    "fs.ftp.connection.mode",
                    config.get(FtpFileBaseOptions.FTP_CONNECTION_MODE).toString());
        }
        ftpOptions.put(
                "fs.ftp.remote.verification.enabled",
                String.valueOf(config.get(FtpFileBaseOptions.FTP_REMOTE_VERIFICATION_ENABLED)));
        ftpOptions.put(
                "fs.ftp.control.encoding", config.get(FtpFileBaseOptions.FTP_CONTROL_ENCODING));
        ftpOptions.put(
                "fs.ftp.control.timeout",
                String.valueOf(config.get(FtpFileBaseOptions.FTP_CONTROL_TIMEOUT)));
        FtpFileBaseOptions.FtpsMode mode = config.get(FtpFileBaseOptions.FTPS_MODE);
        Optional<String> caPath = config.getOptional(FtpFileBaseOptions.FTPS_CA_CERT_PATH);
        if (mode != FtpFileBaseOptions.FtpsMode.NONE) {
            if (config.get(FtpFileBaseOptions.FTP_CONNECTION_MODE)
                            != FtpConnectionMode.PASSIVE_LOCAL
                    || !config.get(FtpFileBaseOptions.FTP_REMOTE_VERIFICATION_ENABLED)) {
                throw new IllegalArgumentException(
                        "FTPS requires connection_mode=passive_local and remote_verification_enabled=true");
            }
            ftpOptions.put(FTPS_MODE, mode.name());
        }
        if (caPath.isPresent()) {
            if (mode == FtpFileBaseOptions.FtpsMode.NONE || caPath.get().trim().isEmpty()) {
                throw new IllegalArgumentException(
                        "ftps_ca_cert_path requires a non-empty path and EXPLICIT or IMPLICIT ftps_mode");
            }
            ftpOptions.put(FTPS_CA_CERT_PATH, caPath.get());
        }
        hadoopConf.setExtraOptions(ftpOptions);
        return hadoopConf;
    }
}
