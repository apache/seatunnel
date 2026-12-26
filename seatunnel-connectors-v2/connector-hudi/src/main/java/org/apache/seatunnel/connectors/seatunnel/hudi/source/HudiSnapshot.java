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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiErrorCode;

import org.apache.avro.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.avro.HoodieAvroUtils;
import org.apache.hudi.avro.model.HoodieActionInstant;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.fs.FSUtils;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieFileFormat;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.TableSchemaResolver;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.CleanerUtils;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;

import lombok.Getter;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.seatunnel.connectors.seatunnel.hudi.util.SchemaUtil.convertSeaTunnelType;

/**
 * The latest completed commit of a COPY_ON_WRITE table and its schema. It is resolved once when the
 * job is created, so that every enumerator plans the same files even if the table is written
 * meanwhile. The methods that take a configuration have to run with the identity that may access
 * the table.
 */
public class HudiSnapshot implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String tablePath;

    /** Timestamp of the last completed commit, null for a table without commits. */
    private final String instant;

    /** Kept as JSON, because Avro 1.8 schemas, as in Spark 2.4, are not serializable. */
    private final String avroSchema;

    @Getter private final CatalogTable catalogTable;

    private HudiSnapshot(
            String tablePath, String instant, String avroSchema, CatalogTable catalogTable) {
        this.tablePath = tablePath;
        this.instant = instant;
        this.avroSchema = avroSchema;
        this.catalogTable = catalogTable;
    }

    public Schema getSchema() {
        return new Schema.Parser().parse(avroSchema);
    }

    /** The state of a job that has not planned this snapshot yet. */
    public HudiSourceState initialState() {
        return new HudiSourceState(instant, schemaFingerprint(), Collections.emptyList(), false);
    }

    /**
     * Returns the snapshot that the saved job was reading. Its rows only fit into the resumed job
     * if the table still has the same schema, because the job is built with the latest one.
     */
    public HudiSnapshot restore(HudiSourceState state) {
        checkSchema(state.getSchemaFingerprint());
        return new HudiSnapshot(tablePath, state.getInstant(), avroSchema, catalogTable);
    }

    /** Fails if a saved job was built with another table schema. */
    public void checkSchema(String savedFingerprint) {
        if (!schemaFingerprint().equals(savedFingerprint)) {
            throw new HudiConnectorException(
                    HudiErrorCode.READ_TABLE_FAILED,
                    String.format(
                            "The schema of Hudi table %s has changed since the saved job was"
                                    + " created. Submit the job without the saved state to read"
                                    + " the latest commit.",
                            tablePath));
        }
    }

    private String schemaFingerprint() {
        return UUID.nameUUIDFromBytes(avroSchema.getBytes(StandardCharsets.UTF_8)).toString();
    }

    public static HudiSnapshot latest(Configuration configuration, String tablePath)
            throws Exception {
        HoodieTableMetaClient metaClient = createMetaClient(configuration, tablePath);
        checkSupported(metaClient, tablePath);
        TableSchemaResolver schemaResolver = new TableSchemaResolver(metaClient);
        if (schemaResolver.getTableInternalSchemaFromCommitMetadata().isPresent()) {
            throw unsupported(tablePath, "uses schema-on-read evolution");
        }
        HoodieInstant lastCommit =
                metaClient
                        .getCommitsTimeline()
                        .filterCompletedInstants()
                        .lastInstant()
                        .orElse(null);
        Schema schema =
                HoodieAvroUtils.removeMetadataFields(schemaResolver.getTableAvroSchema(false));
        return new HudiSnapshot(
                tablePath,
                lastCommit == null ? null : lastCommit.getTimestamp(),
                schema.toString(),
                createCatalogTable(metaClient.getTableConfig(), schema));
    }

    /** Lists the base file of every file group as of the pinned commit. */
    public List<HudiSourceSplit> plan(Configuration configuration) throws IOException {
        if (instant == null) {
            return Collections.emptyList();
        }
        HoodieTableMetaClient metaClient = createMetaClient(configuration, tablePath);
        HoodieTimeline timeline =
                metaClient
                        .getCommitsTimeline()
                        .filterCompletedInstants()
                        .findInstantsBeforeOrEquals(instant);
        if (!timeline.containsInstant(instant)) {
            throw expired();
        }
        List<String> files = new ArrayList<>();
        HoodieTableFileSystemView view = new HoodieTableFileSystemView(metaClient, timeline);
        try {
            for (String partition :
                    FSUtils.getAllPartitionPaths(
                            new HoodieLocalEngineContext(metaClient.getStorageConf()),
                            metaClient.getStorage(),
                            tablePath,
                            false,
                            false)) {
                view.getLatestBaseFiles(partition).map(HoodieBaseFile::getPath).forEach(files::add);
            }
        } finally {
            view.close();
        }
        // Checked after listing: a clean that starts later can only delete files that are already
        // planned, and reading those fails instead of silently skipping rows.
        checkNotCleaned(metaClient);

        Collections.sort(files);
        String schemaFingerprint = schemaFingerprint();
        List<HudiSourceSplit> splits = new ArrayList<>(files.size());
        for (String file : files) {
            splits.add(new HudiSourceSplit(file, splits.size(), schemaFingerprint));
        }
        return splits;
    }

    /** A cleaned file would be missing from the listing, so the snapshot must still be retained. */
    private void checkNotCleaned(HoodieTableMetaClient metaClient) throws IOException {
        metaClient.reloadActiveTimeline();
        for (HoodieInstant clean :
                metaClient
                        .getActiveTimeline()
                        .getCleanerTimeline()
                        .findInstantsAfter(instant)
                        .getInstants()) {
            String earliestRetained;
            if (clean.isCompleted()) {
                earliestRetained =
                        CleanerUtils.getCleanerMetadata(metaClient, clean)
                                .getEarliestCommitToRetain();
            } else {
                HoodieActionInstant retained =
                        CleanerUtils.getCleanerPlan(metaClient, clean).getEarliestInstantToRetain();
                earliestRetained = retained == null ? null : retained.getTimestamp();
            }
            if (StringUtils.isEmpty(earliestRetained)
                    || HoodieTimeline.compareTimestamps(
                            earliestRetained, HoodieTimeline.GREATER_THAN, instant)) {
                throw expired();
            }
        }
    }

    private HudiConnectorException expired() {
        return new HudiConnectorException(
                HudiErrorCode.READ_TABLE_FAILED,
                String.format(
                        "Commit %s of Hudi table %s was cleaned, archived or rolled back before it"
                                + " was planned. Submit the job again to read the latest commit.",
                        instant, tablePath));
    }

    private static HoodieTableMetaClient createMetaClient(
            Configuration configuration, String tablePath) {
        return HoodieTableMetaClient.builder()
                .setBasePath(tablePath)
                .setConf(HadoopFSUtils.getStorageConfWithCopy(configuration))
                .build();
    }

    private static void checkSupported(HoodieTableMetaClient metaClient, String tablePath) {
        HoodieTableConfig tableConfig = metaClient.getTableConfig();
        if (metaClient.getTableType() != HoodieTableType.COPY_ON_WRITE) {
            throw unsupported(tablePath, "has the table type " + metaClient.getTableType());
        }
        if (tableConfig.getBaseFileFormat() != HoodieFileFormat.PARQUET) {
            throw unsupported(
                    tablePath, "has the base file format " + tableConfig.getBaseFileFormat());
        }
        if (tableConfig.getBootstrapBasePath().isPresent()) {
            throw unsupported(tablePath, "is a bootstrapped table");
        }
        if (tableConfig.shouldDropPartitionColumns()) {
            throw unsupported(tablePath, "does not store its partition columns in the data files");
        }
    }

    private static HudiConnectorException unsupported(String tablePath, String reason) {
        return new HudiConnectorException(
                HudiErrorCode.UNSUPPORTED_OPERATION,
                String.format(
                        "The Hudi source only reads COPY_ON_WRITE tables with complete Parquet"
                                + " base files, but table %s %s.",
                        tablePath, reason));
    }

    private static CatalogTable createCatalogTable(HoodieTableConfig tableConfig, Schema schema) {
        TableSchema.Builder tableSchema = TableSchema.builder();
        for (Schema.Field field : schema.getFields()) {
            tableSchema.column(
                    PhysicalColumn.of(
                            field.name(),
                            convertSeaTunnelType(field.name(), field.schema()),
                            (Long) null,
                            field.schema().isNullable(),
                            null,
                            field.doc()));
        }
        List<String> partitionKeys =
                Arrays.stream(tableConfig.getPartitionFields().orElse(new String[0]))
                        .filter(field -> schema.getField(field) != null)
                        .collect(Collectors.toList());
        return CatalogTable.of(
                TableIdentifier.of(
                        "Hudi",
                        StringUtils.defaultIfBlank(tableConfig.getDatabaseName(), "default"),
                        tableConfig.getTableName()),
                tableSchema.build(),
                Collections.emptyMap(),
                partitionKeys,
                null);
    }
}
