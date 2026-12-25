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

package org.apache.seatunnel.connectors.seatunnel.file.ftp.source;

import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.FilePostSyncAction;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileSyncMode;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileSystemType;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.config.FtpFileBaseOptions.FtpsMode;
import org.apache.seatunnel.connectors.seatunnel.file.ftp.config.FtpFileSourceOptions;

import com.google.auto.service.AutoService;

import java.io.Serializable;
import java.util.Arrays;

@AutoService(Factory.class)
public class FtpFileSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return FileSystemType.FTP.getFileSystemPluginName();
    }

    @Override
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        // Schema discovery opens each table using its own options. Reject an outer TLS policy
        // before discovery so a table cannot accidentally send credentials over plain FTP.
        if (context.getOptions().getOptional(ConnectorCommonOptions.TABLE_CONFIGS).isPresent()
                && (context.getOptions().get(FtpFileSourceOptions.FTPS_MODE) != FtpsMode.NONE
                        || context.getOptions()
                                .getOptional(FtpFileSourceOptions.FTPS_CA_CERT_PATH)
                                .isPresent())) {
            throw new IllegalArgumentException(
                    "Set ftps_mode and ftps_ca_cert_path inside each tables_configs entry");
        }
        return () ->
                (SeaTunnelSource<T, SplitT, StateT>)
                        new FtpFileSource(context.getOptions(), discoverTableSchemas(context));
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .exclusive(FtpFileSourceOptions.TABLE_CONFIGS, FtpFileSourceOptions.FILE_PATH)
                .optional(FtpFileSourceOptions.FTP_HOST)
                .optional(FtpFileSourceOptions.FTP_PORT)
                .optional(FtpFileSourceOptions.FTP_USERNAME)
                .optional(FtpFileSourceOptions.FTP_PASSWORD)
                .optional(FileBaseSourceOptions.FILE_FORMAT_TYPE)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        FileFormat.TEXT,
                        FileBaseSourceOptions.ROW_DELIMITER,
                        FileBaseSourceOptions.FIELD_DELIMITER,
                        FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        FileFormat.XML,
                        FileBaseSourceOptions.XML_ROW_TAG,
                        FileBaseSourceOptions.XML_USE_ATTR_FORMAT)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        FileFormat.CSV,
                        FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        Arrays.asList(
                                FileFormat.TEXT,
                                FileFormat.JSON,
                                FileFormat.EXCEL,
                                FileFormat.CSV,
                                FileFormat.XML),
                        ConnectorCommonOptions.SCHEMA)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        Arrays.asList(
                                FileFormat.TEXT, FileFormat.JSON, FileFormat.CSV, FileFormat.XML),
                        FileBaseSourceOptions.ENCODING)
                .optional(FileBaseSourceOptions.PARSE_PARTITION_FROM_PATH)
                .optional(FileBaseSourceOptions.DATE_FORMAT_LEGACY)
                .optional(FileBaseSourceOptions.DATETIME_FORMAT_LEGACY)
                .optional(FileBaseSourceOptions.TIME_FORMAT_LEGACY)
                .optional(FileBaseSourceOptions.FILE_FILTER_PATTERN)
                .optional(FileBaseSourceOptions.COMPRESS_CODEC)
                .optional(FtpFileSourceOptions.FTP_CONNECTION_MODE)
                .optional(FtpFileSourceOptions.FTPS_MODE)
                .optional(FtpFileSourceOptions.FTPS_CA_CERT_PATH)
                .optional(FileBaseSourceOptions.ARCHIVE_COMPRESS_CODEC)
                .optional(FileBaseSourceOptions.NULL_FORMAT)
                .optional(FileBaseSourceOptions.FILENAME_EXTENSION)
                .optional(FileBaseSourceOptions.READ_COLUMNS)
                .optional(
                        FileBaseSourceOptions.SHEET_NAME,
                        FileBaseSourceOptions.EXCEL_ENGINE,
                        FileBaseSourceOptions.EXCEL_USE_HEADER_LINE,
                        FileBaseSourceOptions.POI_EXCEL_MAX_FILE_SIZE)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        FileFormat.MARKDOWN,
                        FileBaseSourceOptions.MARKDOWN_RAG_METADATA_ENABLED)
                .conditional(
                        FileBaseSourceOptions.FILE_FORMAT_TYPE,
                        FileFormat.PDF,
                        FileBaseSourceOptions.PDF_RAG_METADATA_ENABLED)
                .optional(FtpFileSourceOptions.FTP_REMOTE_VERIFICATION_ENABLED)
                .optional(FtpFileSourceOptions.FTP_CONTROL_ENCODING)
                .optional(
                        FtpFileSourceOptions.FTP_CONTROL_TIMEOUT,
                        // A negative value reaches Socket.setSoTimeout, which throws an
                        // IllegalArgumentException that does not name the offending option.
                        Conditions.greaterOrEqual(FtpFileSourceOptions.FTP_CONTROL_TIMEOUT, 0))
                .optional(FileBaseSourceOptions.QUOTE_CHAR)
                .optional(FileBaseSourceOptions.ESCAPE_CHAR)
                .optional(ConnectorCommonOptions.METALAKE_TYPE)
                .optional(
                        FileBaseSourceOptions.DISCOVERY_MODE,
                        FileBaseSourceOptions.SCAN_INTERVAL,
                        FileBaseSourceOptions.START_MODE)
                .optional(
                        FileBaseSourceOptions.SYNC_MODE,
                        FileBaseSourceOptions.TARGET_HADOOP_CONF,
                        FileBaseSourceOptions.UPDATE_STRATEGY,
                        FileBaseSourceOptions.COMPARE_MODE,
                        FileBaseSourceOptions.UPDATE_COMPARE_PARALLELISM,
                        FileBaseSourceOptions.UPDATE_COMPARE_BULK_THRESHOLD)
                .optional(
                        FileBaseSourceOptions.POST_SYNC_ACTION,
                        FileBaseSourceOptions.BACKUP_PATH,
                        FileBaseSourceOptions.RETENTION_MAX_AGE,
                        FileBaseSourceOptions.RETENTION_CHECK_INTERVAL)
                .conditional(
                        FileBaseSourceOptions.SYNC_MODE,
                        FileSyncMode.UPDATE,
                        FileBaseSourceOptions.TARGET_PATH)
                .conditional(
                        FileBaseSourceOptions.POST_SYNC_ACTION,
                        FilePostSyncAction.BACKUP,
                        FileBaseSourceOptions.BACKUP_PATH)
                .optional(FileBaseSourceOptions.RECURSIVE_FILE_SCAN)
                .optional(
                        FileBaseSourceOptions.READ_PARTITIONS,
                        FileBaseSourceOptions.FILE_FILTER_MODIFIED_START,
                        FileBaseSourceOptions.FILE_FILTER_MODIFIED_END,
                        FileBaseSourceOptions.SORT_FILES_BY_MOD_TIME)
                .optional(
                        FileBaseSourceOptions.CSV_USE_HEADER_LINE,
                        FileBaseSourceOptions.BINARY_CHUNK_SIZE,
                        FileBaseSourceOptions.BINARY_COMPLETE_FILE_MODE)
                .build();
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return FtpFileSource.class;
    }
}
