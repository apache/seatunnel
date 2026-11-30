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
package org.apache.seatunnel.connectors.seatunnel.appleads;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;

import java.time.Instant;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Bounded Apple Ads entity and performance report source.
 *
 * <p>It advertises a single table shape across both API modes, entity collections and dated report
 * records.
 */
public final class AppleAdsSource
        implements SeaTunnelSource<SeaTunnelRow, AppleAdsSplit, AppleAdsSplit> {
    private static final long serialVersionUID = 1L;
    static final String IDENTIFIER = "AppleAds";

    private final AppleAdsConfig config;

    public AppleAdsSource(ReadonlyConfig options) {
        config = new AppleAdsConfig(options);
    }

    /**
     * Admits only bounded BATCH execution. A terminal restored split does not automatically start
     * another cross-job incremental batch.
     */
    @Override
    public void setJobContext(JobContext context) {
        if (JobMode.STREAMING.equals(context.getJobMode())) {
            throw new IllegalArgumentException("AppleAds requires BATCH mode");
        }
    }

    @Override
    public String getPluginName() {
        return IDENTIFIER;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    /**
     * Exposes one stable nine-string schema across both API modes. Parent/date/geography columns
     * remain nullable where the selected provider operation has no such dimension.
     */
    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "resource", BasicType.STRING_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "api_mode", BasicType.STRING_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "account_id", BasicType.STRING_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "entity_id", BasicType.STRING_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "campaign_id", BasicType.STRING_TYPE, 0, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "ad_group_id", BasicType.STRING_TYPE, 0, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "report_date", BasicType.STRING_TYPE, 0, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "country_or_region",
                                        BasicType.STRING_TYPE,
                                        0,
                                        true,
                                        null,
                                        null))
                        .column(
                                PhysicalColumn.of(
                                        "record", BasicType.STRING_TYPE, 0, false, null, null))
                        .build();
        return Collections.singletonList(
                CatalogTable.of(
                        TableIdentifier.of(IDENTIFIER, TablePath.DEFAULT),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null));
    }

    /**
     * Creates a side-effect-free reader; provider connections are opened only by its owned fetch
     * worker after assignment and restored-scope admission.
     */
    @Override
    public SourceReader<SeaTunnelRow, AppleAdsSplit> createReader(SourceReader.Context context) {
        return new AppleAdsReader(config, context);
    }

    /**
     * Freezes the job cutoff and report calendar before the first reader assignment. Coordinator
     * snapshots can therefore recover a request-free pre-assignment boundary.
     */
    @Override
    public SourceSplitEnumerator<AppleAdsSplit, AppleAdsSplit> createEnumerator(
            SourceSplitEnumerator.Context<AppleAdsSplit> context) {
        return new Enumerator(context, config, new AppleAdsSplit(config, Instant.now()));
    }

    /**
     * Rejects incompatible saved query scope before copying the coordinator fallback. Native
     * reader-restored positions take precedence through the engine split-return lifecycle.
     */
    @Override
    public SourceSplitEnumerator<AppleAdsSplit, AppleAdsSplit> restoreEnumerator(
            SourceSplitEnumerator.Context<AppleAdsSplit> context, AppleAdsSplit checkpoint) {
        checkpoint.validate(config);
        return new Enumerator(context, config, checkpoint);
    }

    /**
     * Freezes the job clock before reader assignment and returns saved scope on reassignment.
     *
     * <p>This covers a coordinator checkpoint taken before the active subtask receives its split.
     */
    static final class Enumerator implements SourceSplitEnumerator<AppleAdsSplit, AppleAdsSplit> {
        private final Context<AppleAdsSplit> context;
        private final AppleAdsConfig config;
        private final Set<Integer> inactive = new HashSet<>();
        private AppleAdsSplit latest;
        private boolean running;
        private boolean assigned;

        Enumerator(Context<AppleAdsSplit> context, AppleAdsConfig config, AppleAdsSplit starting) {
            this.context = context;
            this.config = config;
            latest = starting.copy();
        }

        /**
         * Performs no network or assignment work. Reader registration and run share the context
         * lock, so their arrival order cannot create a second account split.
         */
        @Override
        public void open() {}

        /**
         * Enables dispatch under the context lock and handles readers that registered before run.
         * Only reader zero receives the single copied account traversal.
         */
        @Override
        public void run() {
            synchronized (context) {
                running = true;
                context.registeredReaders().forEach(this::dispatch);
            }
        }

        @Override
        public int currentUnassignedSplitSize() {
            synchronized (context) {
                return assigned ? 0 : 1;
            }
        }

        /**
         * Installs the active reader's copied recovered position as the new fallback. Returned
         * state is validated before it can be reassigned; empty returns do not reset progress.
         */
        @Override
        public void addSplitsBack(List<AppleAdsSplit> splits, int subtask) {
            synchronized (context) {
                if (splits.isEmpty()) {
                    return;
                }
                if (subtask != 0 || splits.size() != 1) {
                    throw new IllegalStateException("Invalid AppleAds splits returned by reader");
                }
                AppleAdsSplit recovered = splits.get(0);
                recovered.validate(config);
                latest = recovered.copy();
                assigned = false;
                if (context.registeredReaders().contains(0)) {
                    dispatch(0);
                }
            }
        }

        /**
         * Serializes registration with run and returned-split assignment. Other readers are marked
         * finished once and cannot issue account queries.
         */
        @Override
        public void registerReader(int subtask) {
            synchronized (context) {
                dispatch(subtask);
            }
        }

        /**
         * Uses the same registration path for a repeated split request; no independent assignment
         * state or second provider traversal is introduced.
         */
        @Override
        public void handleSplitRequest(int subtask) {
            registerReader(subtask);
        }

        /**
         * Copies the coordinator fallback under the context lock. It is not a substitute for the
         * active reader snapshot; native reader restoration supplies its accepted row position.
         */
        @Override
        public AppleAdsSplit snapshotState(long checkpointId) {
            synchronized (context) {
                return latest.copy();
            }
        }

        /**
         * Does not acknowledge provider state: this enumerator owns only local copied assignment
         * fallback, and remote reads have no commit callback.
         */
        @Override
        public void notifyCheckpointComplete(long checkpointId) {}

        /**
         * Owns no sockets or executors. Their cancellation belongs to the active source reader,
         * which can abort independently of this context lock.
         */
        @Override
        public void close() {}

        /**
         * Assigns one copy to reader zero and closes other readers. The caller always owns the
         * context lock; assignment cannot race the coordinator fallback update.
         */
        private void dispatch(int reader) {
            if (!running) {
                return;
            }
            if (reader == 0 && !assigned) {
                context.assignSplit(0, latest.copy());
                assigned = true;
            } else if (reader != 0 && inactive.add(reader)) {
                context.signalNoMoreSplits(reader);
            }
        }
    }
}
