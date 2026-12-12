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

package org.apache.seatunnel.api.sink.multitablesink;

import org.apache.seatunnel.api.common.error.RowErrorHandlingFatalException;
import org.apache.seatunnel.api.common.multitable.MultiTableFailedTable;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.common.multitable.MultiTableFailurePhase;
import org.apache.seatunnel.api.options.MultiTableFailurePolicy;
import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.SchemaChangePolicy;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.CreateTableEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.tracing.MDCTracer;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.HashUtils;
import org.apache.seatunnel.common.utils.function.RunnableWithException;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * A composite {@link SinkWriter} that distributes rows to multiple per-table sub-writers via async
 * blocking queues.
 *
 * <p>Incoming rows are routed to one of {@code queueSize} {@link BlockingQueue}s. Each queue is
 * consumed by a dedicated {@link MultiTableWriterRunnable} thread that dispatches rows to the
 * appropriate sub-writer. Routing is based on the row's primary key hash for ordered delivery, or
 * random selection when no primary key exists.
 *
 * <p>Thread pool sizing is {@code queueSize * 2}, with half for queue consumer threads and half for
 * parallel timer flush and {@link #prepareCommit(long)} tasks. These operations synchronize with
 * the consumer threads through locks on each {@link MultiTableWriterRunnable} instance.
 */
@Slf4j
public class MultiTableSinkWriter
        implements SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState>,
                SupportSchemaEvolutionSinkWriter {

    private static final long EXECUTOR_CLOSE_TIMEOUT_SECONDS = 60L;
    private static final CompletableFuture<Throwable> TIMER_FLUSH_CLOSED =
            CompletableFuture.completedFuture(null);

    private final Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters;
    private final Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext;
    private final ConcurrentMap<SinkIdentifier, SinkContextProxy> proxyContexts =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Optional<Integer>> sinkPrimaryKeys =
            new ConcurrentHashMap<>();
    private final List<ConcurrentMap<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>>>
            sinkWritersWithIndex;
    private final List<MultiTableWriterRunnable> runnable = new ArrayList<>();
    private final List<SinkWriterTemplate> sinkWriterTemplates = new ArrayList<>();
    private final Random random = new Random();
    private final List<BlockingQueue<MultiTableWriterRunnable.QueueElement>> blockingQueues =
            new ArrayList<>();
    private final ExecutorService executorService;
    private final AtomicReference<CompletableFuture<Throwable>> activeTimerFlush =
            new AtomicReference<>();
    private final MultiTableFailurePolicy failurePolicy;
    private final JobMode jobMode;
    private final int tableRetryTimes;
    private final int tableRetryIntervalSeconds;
    private final RuntimeSinkWriterFactory runtimeSinkWriterFactory;
    private final Map<String, List<SchemaChangeType>> supportedSchemaChangeTypesByTable;
    private final Map<String, List<SinkIdentifier>> sinkIdentifiersByTable =
            new ConcurrentHashMap<>();
    static final int MAX_RUNTIME_TABLES = 1000;

    // Keyed by the source route, with the schema last applied to all its writer replicas.
    private final ConcurrentMap<String, CatalogTable> runtimeCreatedTables =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, MultiTableFailedTable> failedTables =
            new ConcurrentHashMap<>();
    private MultiTableResourceManager resourceManager;
    private boolean resourceManagerInitialized;
    private volatile MultiTableRowErrorHandler rowErrorHandler;
    private volatile boolean submitted = false;
    private volatile Throwable fatalThrowable;
    private volatile String fatalTableId;

    /**
     * Creates a MultiTableSinkWriter that distributes writes across multiple queues.
     *
     * <p>Initializes a fixed thread pool of size {@code queueSize * 2}: half the threads run {@link
     * MultiTableWriterRunnable} consumers that drain the blocking queues, and the other half are
     * reserved for timer flush and parallel {@link #prepareCommit(long)} tasks. Each sub-writer is
     * assigned to a queue using the formula {@code sinkIdentifier.getIndex() % queueSize}.
     *
     * @param sinkWriters map of sink identifiers to their corresponding writers
     * @param queueSize number of blocking queues (and consumer threads) to create
     * @param sinkWritersContext map of sink identifiers to their writer contexts
     */
    public MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                MultiTableFailurePolicy.FAIL_FAST,
                JobMode.BATCH,
                Collections.emptyList(),
                0,
                0);
    }

    public MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                Collections.emptyList(),
                0,
                0);
    }

    public MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            int tableRetryTimes,
            int tableRetryIntervalSeconds) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                Collections.emptyList(),
                tableRetryTimes,
                tableRetryIntervalSeconds);
    }

    public MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                initialFailedTables,
                0,
                0);
    }

    public MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables,
            int tableRetryTimes,
            int tableRetryIntervalSeconds) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                initialFailedTables,
                tableRetryTimes,
                tableRetryIntervalSeconds,
                Collections.emptyList(),
                null);
    }

    MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables,
            int tableRetryTimes,
            int tableRetryIntervalSeconds,
            List<SinkWriterTemplate> sinkWriterTemplates) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                initialFailedTables,
                tableRetryTimes,
                tableRetryIntervalSeconds,
                sinkWriterTemplates,
                null);
    }

    MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables,
            int tableRetryTimes,
            int tableRetryIntervalSeconds,
            Map<String, List<SchemaChangeType>> supportedSchemaChangeTypesByTable) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                initialFailedTables,
                tableRetryTimes,
                tableRetryIntervalSeconds,
                Collections.emptyList(),
                null,
                Collections.emptyMap(),
                supportedSchemaChangeTypesByTable);
    }

    MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables,
            int tableRetryTimes,
            int tableRetryIntervalSeconds,
            List<SinkWriterTemplate> sinkWriterTemplates,
            RuntimeSinkWriterFactory runtimeSinkWriterFactory) {
        this(
                sinkWriters,
                queueSize,
                sinkWritersContext,
                failurePolicy,
                jobMode,
                initialFailedTables,
                tableRetryTimes,
                tableRetryIntervalSeconds,
                sinkWriterTemplates,
                runtimeSinkWriterFactory,
                Collections.emptyMap(),
                null);
    }

    MultiTableSinkWriter(
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters,
            int queueSize,
            Map<SinkIdentifier, SinkWriter.Context> sinkWritersContext,
            MultiTableFailurePolicy failurePolicy,
            JobMode jobMode,
            Collection<MultiTableFailedTable> initialFailedTables,
            int tableRetryTimes,
            int tableRetryIntervalSeconds,
            List<SinkWriterTemplate> sinkWriterTemplates,
            RuntimeSinkWriterFactory runtimeSinkWriterFactory,
            Map<SinkIdentifier, SinkContextProxy> proxyContexts,
            Map<String, List<SchemaChangeType>> supportedSchemaChangeTypesByTable) {
        if (!sinkWriterTemplates.isEmpty() && sinkWriterTemplates.size() != queueSize) {
            throw new IllegalArgumentException(
                    "The runtime sink writer template count must match the queue count");
        }
        this.sinkWriters = sinkWriters;
        this.sinkWritersContext = sinkWritersContext;
        this.failurePolicy = failurePolicy;
        this.jobMode = jobMode;
        this.tableRetryTimes = Math.max(0, tableRetryTimes);
        this.tableRetryIntervalSeconds = Math.max(0, tableRetryIntervalSeconds);
        this.runtimeSinkWriterFactory = runtimeSinkWriterFactory;
        if (proxyContexts != null) {
            this.proxyContexts.putAll(proxyContexts);
        }
        this.supportedSchemaChangeTypesByTable = supportedSchemaChangeTypesByTable;
        AtomicInteger cnt = new AtomicInteger(0);
        executorService =
                MDCTracer.tracing(
                        Executors.newFixedThreadPool(
                                // Reserve one thread per queue for flush and prepare commit tasks.
                                queueSize * 2,
                                runnable -> {
                                    Thread thread = new Thread(runnable);
                                    thread.setDaemon(true);
                                    thread.setName(
                                            "st-multi-table-sink-writer"
                                                    + "-"
                                                    + cnt.incrementAndGet());
                                    return thread;
                                }));
        sinkWritersWithIndex = new ArrayList<>();
        for (int i = 0; i < queueSize; i++) {
            BlockingQueue<MultiTableWriterRunnable.QueueElement> queue =
                    new LinkedBlockingQueue<>(1024);
            Map<String, SinkWriter<SeaTunnelRow, ?, ?>> tableIdWriterMap = new HashMap<>();
            ConcurrentMap<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkIdentifierMap =
                    new ConcurrentHashMap<>();
            int queueIndex = i;
            sinkWriters.entrySet().stream()
                    .filter(entry -> entry.getKey().getIndex() % queueSize == queueIndex)
                    .forEach(
                            entry -> {
                                tableIdWriterMap.put(
                                        entry.getKey().getTableIdentifier(), entry.getValue());
                                sinkIdentifierMap.put(entry.getKey(), entry.getValue());
                                sinkIdentifiersByTable
                                        .computeIfAbsent(
                                                entry.getKey().getTableIdentifier(),
                                                key ->
                                                        Collections.synchronizedList(
                                                                new ArrayList<>()))
                                        .add(entry.getKey());
                            });

            sinkWritersWithIndex.add(sinkIdentifierMap);
            if (sinkWriterTemplates.isEmpty()) {
                this.sinkWriterTemplates.add(
                        sinkIdentifierMap.entrySet().stream()
                                .findFirst()
                                .map(
                                        entry ->
                                                new SinkWriterTemplate(
                                                        (SupportMultiTableSinkWriter<?>)
                                                                entry.getValue(),
                                                        sinkWritersContext.get(entry.getKey()),
                                                        entry.getKey().getIndex()))
                                .orElse(null));
            } else {
                this.sinkWriterTemplates.add(sinkWriterTemplates.get(i));
            }
            blockingQueues.add(queue);
            MultiTableWriterRunnable r =
                    new MultiTableWriterRunnable(
                            tableIdWriterMap,
                            queue,
                            failurePolicy.continueOtherTables(),
                            this::handleRuntimeTableFailure,
                            this.tableRetryTimes,
                            this.tableRetryIntervalSeconds,
                            queueSize > 1);
            runnable.add(r);
        }
        log.info("init multi table sink writer, queue size: {}", queueSize);
        initResourceManager(queueSize);
        registerInitialFailedTables(initialFailedTables);
    }

    public void setRowErrorHandler(MultiTableRowErrorHandler rowErrorHandler) {
        this.rowErrorHandler = rowErrorHandler;
        for (MultiTableWriterRunnable writerRunnable : runnable) {
            writerRunnable.setRowErrorHandler(rowErrorHandler);
        }
    }

    public void setWriteSuccessHandler(Consumer<SeaTunnelRow> writeSuccessHandler) {
        for (MultiTableWriterRunnable writerRunnable : runnable) {
            writerRunnable.setWriteSuccessHandler(writeSuccessHandler);
        }
    }

    void registerRestoredRuntimeCreatedTables(Collection<CatalogTable> catalogTables) {
        if (catalogTables == null || catalogTables.isEmpty()) {
            return;
        }
        catalogTables.forEach(
                catalogTable ->
                        runtimeCreatedTables.put(
                                catalogTable.getTablePath().getFullName(), catalogTable));
    }

    /**
     * Initializes the shared {@link MultiTableResourceManager} from the first available writer and
     * broadcasts it to all sub-writers.
     *
     * <p>This is a one-shot initialization: the resource manager is created by the first writer via
     * {@link SupportMultiTableSinkWriter#initMultiTableResourceManager}, then distributed to every
     * writer through {@link SupportMultiTableSinkWriter#setMultiTableResourceManager}. Also
     * populates the {@link #sinkPrimaryKeys} map used for hash-based row routing in {@link
     * #write(SeaTunnelRow)}.
     *
     * @param queueSize the number of queues, passed to the resource manager for sizing
     */
    private void initResourceManager(int queueSize) {
        Optional<SinkWriterTemplate> resourceTemplate =
                sinkWriterTemplates.stream()
                        .filter(Objects::nonNull)
                        .filter(template -> template.getWriter() != null)
                        .findFirst();
        if (resourceTemplate.isPresent()) {
            resourceManager =
                    resourceTemplate
                            .get()
                            .getWriter()
                            .initMultiTableResourceManager(sinkWriters.size(), queueSize);
            resourceManagerInitialized = true;
        }

        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> writerMap =
                    sinkWritersWithIndex.get(i);
            for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> entry :
                    writerMap.entrySet()) {
                SupportMultiTableSinkWriter<?> sink =
                        ((SupportMultiTableSinkWriter<?>) entry.getValue());
                sink.setMultiTableResourceManager(resourceManager, i);
                sinkPrimaryKeys.put(entry.getKey().getTableIdentifier(), sink.primaryKey());
            }
        }
    }

    /**
     * Checks all async writer threads for errors and propagates any exception to the caller.
     *
     * <p>Each {@link MultiTableWriterRunnable} captures exceptions thrown during write into a
     * volatile field. This method iterates over all runnables and re-throws the first error found
     * through the checked {@link IOException} contract already declared by the schema-change, write
     * and snapshot APIs.
     */
    private void subSinkErrorCheck() throws IOException {
        IOException failure = currentSubSinkFailure();
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Converts the first observed queue-worker failure into {@link IOException} so coordinator
     * entry points keep one consistent failure channel.
     */
    private IOException currentSubSinkFailure() {
        if (fatalThrowable != null) {
            return buildIOException(buildFailureSummary(), fatalThrowable);
        }
        for (MultiTableWriterRunnable writerRunnable : runnable) {
            Throwable throwable = writerRunnable.getThrowable();
            if (throwable != null) {
                if (throwable instanceof IOException) {
                    return (IOException) throwable;
                }
                return new IOException(
                        String.format(
                                "table %s sink throw error", writerRunnable.getCurrentTableId()),
                        throwable);
            }
        }
        if (failurePolicy.continueOtherTables()
                && sinkPrimaryKeys.isEmpty()
                && !failedTables.isEmpty()) {
            return buildIOException(buildIsolatedFailureSummary(), getFirstFailureCause());
        }
        return null;
    }

    /**
     * Wraps non-IO failures so callers that already rely on {@link IOException} can keep one
     * predictable error type.
     */
    private IOException buildIOException(String message, Throwable failure) {
        if (failure instanceof IOException && message.equals(failure.getMessage())) {
            return (IOException) failure;
        }
        return new IOException(message, failure);
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        subSinkErrorCheck();
        if (!hasSourceMatchedWriter(event)) {
            return;
        }
        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();
        List<SchemaChangeFailure> failures;
        if (event instanceof CreateTableEvent && failurePolicy.continueOtherTables()) {
            // CREATE is idempotent. Back off on the caller so no queue worker holds its
            // monitor between attempts. The caller still orders CREATE before its rows.
            Map<SinkIdentifier, Integer> registrationRetries = new HashMap<>();
            Map<SinkIdentifier, Integer> ddlRetries = new HashMap<>();
            Set<SinkIdentifier> completedTargets = new HashSet<>();
            do {
                failures = enqueueSchemaChangeBarrier(event, completedTargets);
                if (failures.isEmpty()
                        || failures.stream()
                                .anyMatch(
                                        failure ->
                                                (failure.registration
                                                                                ? registrationRetries
                                                                                : ddlRetries)
                                                                        .getOrDefault(
                                                                                failure.target, 0)
                                                                >= tableRetryTimes
                                                        || containsFatalRowErrorHandlingFailure(
                                                                failure.getError()))) {
                    break;
                }
                failures.forEach(
                        failure ->
                                (failure.registration ? registrationRetries : ddlRetries)
                                        .merge(failure.target, 1, Integer::sum));
                log.warn(
                        "Retry runtime CREATE for {} (up to {} retries per operation)",
                        event.tablePath(),
                        tableRetryTimes,
                        failures.get(0).getError());
                try {
                    waitBeforeTableRetry();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IOException(
                            "Interrupted retrying runtime CREATE for " + event.tablePath(), error);
                }
            } while (true);
        } else {
            failures = enqueueSchemaChangeBarrier(event, Collections.emptySet());
        }
        for (SchemaChangeFailure failure : failures) {
            handleTableFailure(
                    failure.getTableId(), MultiTableFailurePhase.CHECKPOINT, failure.getError());
        }
        waitRuntimeTableFailuresHandled();
        subSinkErrorCheck();
    }

    /**
     * Keeps the schema-change path on the legacy source-table contract so unrelated table events
     * can still return immediately without waking queue workers.
     */
    private boolean hasSourceMatchedWriter(SchemaChangeEvent event) throws IOException {
        String tableId = event.tablePath().getFullName();
        if (event instanceof CreateTableEvent) {
            CatalogTable table = ((CreateTableEvent) event).getChangeAfter();
            if (table == null || !event.tablePath().equals(table.getTablePath())) {
                throw new IOException(
                        "CreateTableEvent identity does not match its catalog table: " + tableId);
            }
            if (isTableFailed(tableId)) {
                return false;
            }
            if (!runtimeCreatedTables.containsKey(tableId)
                    && runtimeCreatedTables.size() >= MAX_RUNTIME_TABLES
                    && sinkWriters.keySet().stream()
                            .noneMatch(key -> tableId.equals(key.getTableIdentifier()))) {
                throw new IOException(
                        "Runtime sink table limit ("
                                + MAX_RUNTIME_TABLES
                                + ") reached while registering "
                                + tableId);
            }
            // Runtime table creation is driven by the configured factory and the writer templates,
            // not by the startup writer map. A job that starts with no tables at all has an empty
            // startup map, so gating only on it would drop the CreateTableEvent for the very first
            // runtime table and leave it permanently unregistered.
            if (runtimeSinkWriterFactory != null) {
                if (!runtimeSinkWriterFactory.supportsNewlyCreatedTable()) {
                    throw new IOException(
                            String.format(
                                    "Sink %s does not support runtime newly created table %s",
                                    runtimeSinkWriterFactory.sinkType(), tableId));
                }
                return true;
            }
            boolean supported =
                    sinkWriters.values().stream()
                            .anyMatch(
                                    writer ->
                                            writer instanceof SupportMultiTableSinkWriter
                                                    && ((SupportMultiTableSinkWriter<?>) writer)
                                                            .supportsNewlyCreatedTable());
            if (!supported) {
                throw new IOException(
                        "Sink does not support runtime newly created table " + tableId);
            }
            return true;
        }
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriterEntry :
                    sinkWritersWithIndex.get(i).entrySet()) {
                if (sinkWriterEntry.getKey().getTableIdentifier().equals(tableId)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Collects every sub-writer that must observe this schema change event. We first route by the
     * source table identifier carried by the event, then fan the same event out to sibling
     * sub-writers that report the same physical sink table identifier.
     *
     * @throws IOException when registering a newly created table fails and the configured failure
     *     policy does not allow the job to continue with the remaining tables
     */
    private List<SchemaChangeDispatchTarget> collectSchemaChangeDispatchTargets(
            SchemaChangeEvent event, List<SchemaChangeFailure> schemaChangeFailures)
            throws IOException {
        String tableId = event.tablePath().getFullName();
        if (isTableFailed(tableId)) {
            log.warn("Skip schema change for failed table {}", tableId);
            return Collections.emptyList();
        }
        if (event instanceof CreateTableEvent) {
            if (!registerNewlyCreatedTable((CreateTableEvent) event, schemaChangeFailures)) {
                return Collections.emptyList();
            }
        }
        Set<String> primarySharedSinkIds = new HashSet<>();
        Set<SinkIdentifier> primaryDispatchedKeys = new HashSet<>();
        List<SchemaChangeDispatchTarget> dispatchTargets = new ArrayList<>();
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriterEntry :
                    sinkWritersWithIndex.get(i).entrySet()) {
                if (sinkWriterEntry.getKey().getTableIdentifier().equals(tableId)) {
                    dispatchTargets.add(
                            new SchemaChangeDispatchTarget(
                                    sinkWriterEntry.getKey(),
                                    sinkWriterEntry.getValue(),
                                    getSupportedSchemaChangeTypes(sinkWriterEntry.getKey()),
                                    "source-match"));
                    primaryDispatchedKeys.add(sinkWriterEntry.getKey());
                    extractPhysicalSinkIdentifier(sinkWriterEntry.getValue())
                            .ifPresent(primarySharedSinkIds::add);
                }
            }
        }
        // CREATE initializes only the new source writer. Broadcasting it to a sibling sharing
        // the target would overwrite that sibling's resolved schema with unrelated metadata.
        if (event instanceof CreateTableEvent || primarySharedSinkIds.isEmpty()) {
            return dispatchTargets;
        }

        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriterEntry :
                    sinkWritersWithIndex.get(i).entrySet()) {
                if (primaryDispatchedKeys.contains(sinkWriterEntry.getKey())
                        || isTableFailed(sinkWriterEntry.getKey().getTableIdentifier())) {
                    continue;
                }
                Optional<String> siblingPhysicalSinkId =
                        extractPhysicalSinkIdentifier(sinkWriterEntry.getValue());
                if (siblingPhysicalSinkId.isPresent()
                        && primarySharedSinkIds.contains(siblingPhysicalSinkId.get())) {
                    dispatchTargets.add(
                            new SchemaChangeDispatchTarget(
                                    sinkWriterEntry.getKey(),
                                    sinkWriterEntry.getValue(),
                                    getSupportedSchemaChangeTypes(sinkWriterEntry.getKey()),
                                    "shared-physical-sink " + siblingPhysicalSinkId.get()));
                }
            }
        }
        return dispatchTargets;
    }

    /**
     * Routes schema changes through the same queue workers as data rows. Every queue must first
     * drain older rows, then all workers stop at the shared barrier, and only then does one worker
     * mutate the shared sink schema.
     */
    private List<SchemaChangeFailure> enqueueSchemaChangeBarrier(
            SchemaChangeEvent event, Set<SinkIdentifier> completedTargets) throws IOException {
        List<SchemaChangeFailure> schemaChangeFailures =
                Collections.synchronizedList(new ArrayList<>());
        SchemaChangeBarrier schemaChangeBarrier =
                new SchemaChangeBarrier(
                        event,
                        runnable.size(),
                        schemaChangeEvent ->
                                dispatchSchemaChangeToTargets(
                                        schemaChangeEvent, schemaChangeFailures, completedTargets));
        try {
            for (BlockingQueue<MultiTableWriterRunnable.QueueElement> blockingQueue :
                    blockingQueues) {
                offerQueueElement(
                        blockingQueue,
                        MultiTableWriterRunnable.schemaChangeRequest(schemaChangeBarrier));
            }
            // A worker can fail after applySchemaChange's last error check but before its barrier
            // request is enqueued. In that window the worker has already drained its queue and
            // cannot fail the newly enqueued request, so recheck only after every request is
            // visible to close the lost-notification race.
            subSinkErrorCheck();
        } catch (Throwable error) {
            schemaChangeBarrier.fail(error);
            throwAsIOException(error);
        }
        schemaChangeBarrier.awaitCompletion();
        return schemaChangeFailures;
    }

    /**
     * Runs the final schema-change fan-out only after every queue worker has already drained older
     * rows and reached the shared barrier.
     */
    private void dispatchSchemaChangeToTargets(
            SchemaChangeEvent event,
            List<SchemaChangeFailure> schemaChangeFailures,
            Set<SinkIdentifier> completedTargets)
            throws IOException {
        List<SchemaChangeDispatchTarget> dispatchTargets =
                collectSchemaChangeDispatchTargets(event, schemaChangeFailures);
        for (SchemaChangeDispatchTarget dispatchTarget : dispatchTargets) {
            SinkIdentifier target = dispatchTarget.getSinkIdentifier();
            if (completedTargets.contains(target)) {
                continue;
            }
            try {
                applySchemaChangeToTarget(event, dispatchTarget);
                if (event instanceof CreateTableEvent && failurePolicy.continueOtherTables()) {
                    completedTargets.add(target);
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throwAsIOException(error);
            } catch (Throwable error) {
                if (failurePolicy.continueOtherTables()) {
                    schemaChangeFailures.add(
                            new SchemaChangeFailure(
                                    target.getTableIdentifier(), target, false, error));
                    continue;
                }
                throwAsIOException(error);
            }
        }
        CatalogTable updatedTable = event.getChangeAfter();
        String tableId = event.tablePath().getFullName();
        if (!(event instanceof CreateTableEvent)
                && updatedTable != null
                && !dispatchTargets.isEmpty()
                && schemaChangeFailures.stream()
                        .noneMatch(failure -> tableId.equals(failure.getTableId()))) {
            runtimeCreatedTables.replace(tableId, updatedTable);
            if (runtimeCreatedTables.containsKey(tableId)) {
                dispatchTargets.stream()
                        .filter(
                                target ->
                                        tableId.equals(
                                                target.getSinkIdentifier().getTableIdentifier()))
                        .map(SchemaChangeDispatchTarget::getWriter)
                        .filter(SupportMultiTableSinkWriter.class::isInstance)
                        .map(writer -> ((SupportMultiTableSinkWriter<?>) writer).primaryKey())
                        .findFirst()
                        .ifPresent(key -> sinkPrimaryKeys.put(tableId, key));
            }
        }
    }

    /**
     * Applies the schema change to one sub-writer while every queue worker is already waiting on
     * the shared schema-change barrier.
     */
    private void applySchemaChangeToTarget(
            SchemaChangeEvent event, SchemaChangeDispatchTarget dispatchTarget) throws Throwable {
        log.info(
                "Start apply schema change for table {} sub-writer {} ({})",
                dispatchTarget.getSinkIdentifier().getTableIdentifier(),
                dispatchTarget.getSinkIdentifier().getIndex(),
                dispatchTarget.getReason());
        List<SchemaChangeType> supportedTypes = dispatchTarget.getSupportedSchemaChangeTypes();
        if (supportedTypes != null) {
            if (!SchemaChangePolicy.isSupported(event, supportedTypes)
                    && SchemaChangePolicy.isSafeToIgnore(event)) {
                log.warn(
                        "Drop unsupported comment-only schema change event {} for table {} "
                                + "because its sub-sink does not advertise this capability.",
                        event.getEventType(),
                        dispatchTarget.getSinkIdentifier().getTableIdentifier());
                return;
            }
            SchemaChangePolicy.validateSupported(event, supportedTypes, event.getJobId());
        }
        TableOperation<Void> apply =
                () -> {
                    if (dispatchTarget.getWriter() instanceof SupportSchemaEvolutionSinkWriter) {
                        ((SupportSchemaEvolutionSinkWriter) dispatchTarget.getWriter())
                                .applySchemaChange(event);
                    } else if (SchemaChangePolicy.overridesDeprecatedSchemaChangeMethod(
                            dispatchTarget.getWriter())) {
                        log.warn(
                                "Sink writer {} for table {} still uses the deprecated "
                                        + "SinkWriter.applySchemaChange method. Migrate it to "
                                        + "SupportSchemaEvolutionSinkWriter.",
                                dispatchTarget.getWriter().getClass().getName(),
                                dispatchTarget.getSinkIdentifier().getTableIdentifier());
                        dispatchTarget.getWriter().applySchemaChange(event);
                    } else {
                        log.warn(
                                "Drop schema change event {} for table {} because sink writer {} "
                                        + "inherits the deprecated no-op applySchemaChange method. "
                                        + "This compatibility fallback will be removed in the next "
                                        + "release; implement SupportSchemaEvolutionSinkWriter, disable "
                                        + "schema-changes.enabled, or exclude this event type.",
                                event.getEventType(),
                                dispatchTarget.getSinkIdentifier().getTableIdentifier(),
                                dispatchTarget.getWriter().getClass().getName());
                    }
                    return null;
                };
        if (event instanceof CreateTableEvent) {
            apply.execute();
        } else {
            executeWithTableRetry(
                    dispatchTarget.getSinkIdentifier().getTableIdentifier(),
                    MultiTableFailurePhase.CHECKPOINT,
                    apply);
        }
        log.info(
                "Finish apply schema change for table {} sub-writer {} ({})",
                dispatchTarget.getSinkIdentifier().getTableIdentifier(),
                dispatchTarget.getSinkIdentifier().getIndex(),
                dispatchTarget.getReason());
    }

    private List<SchemaChangeType> getSupportedSchemaChangeTypes(SinkIdentifier sinkIdentifier) {
        if (supportedSchemaChangeTypesByTable == null) {
            return null;
        }
        String tableIdentifier = sinkIdentifier.getTableIdentifier();
        // A present null preserves the one-release legacy writer compatibility window. A missing
        // table is an unresolved capability lookup and must continue to reject layout changes.
        return supportedSchemaChangeTypesByTable.containsKey(tableIdentifier)
                ? supportedSchemaChangeTypesByTable.get(tableIdentifier)
                : Collections.emptyList();
    }

    private Optional<String> extractPhysicalSinkIdentifier(SinkWriter<SeaTunnelRow, ?, ?> writer) {
        if (writer instanceof SupportSchemaEvolutionSinkWriter) {
            Optional<String> physicalSinkIdentifier =
                    ((SupportSchemaEvolutionSinkWriter) writer).getPhysicalSinkTableIdentifier();
            return physicalSinkIdentifier == null ? Optional.empty() : physicalSinkIdentifier;
        }
        return Optional.empty();
    }

    /**
     * Creates one per-queue sink writer for a table discovered after job startup.
     *
     * <p>The table identifier stored in the multi-table writer map always follows the upstream
     * source table path. Individual sink writers are responsible for translating it to their
     * physical target naming rules.
     *
     * <p>Lock-ordering contract: this method only runs on the schema-change barrier dispatcher,
     * that is the last queue worker to reach {@code SchemaChangeBarrier#reachBarrier()}. At that
     * moment every queue worker, the dispatcher included, is parked inside {@link
     * MultiTableWriterRunnable#run()} while holding its own runnable monitor, and every coordinator
     * path that mutates the per-queue writer registries ({@link #snapshotState(long)}, {@link
     * #prepareCommit(long)}, {@code aggregatedFlush}, {@link #close()}, {@code removeTableWriters})
     * blocks on those monitors until the barrier latch is released. The barrier therefore already
     * gives the dispatcher exclusive access to those registries. Acquiring {@code runnable.get(i)}
     * here would instead wait for a monitor held by a parked worker that itself waits for this
     * dispatcher to count the latch down, a deterministic lock/latch cycle as soon as more than one
     * queue exists ({@code multi_table_sink_replica > 1}). Registration must never take a runnable
     * monitor; the latch count-down inside the barrier publishes the new writer to the parked
     * workers before they resume consuming rows.
     */
    private boolean registerNewlyCreatedTable(
            CreateTableEvent event, List<SchemaChangeFailure> failures) throws IOException {
        CatalogTable catalogTable = event.getChangeAfter();
        if (catalogTable == null) {
            throw new IOException(
                    "CreateTableEvent must carry changeAfter when registering a new sink writer");
        }
        String tableIdentifier = event.tablePath().getFullName();
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            SinkWriterTemplate sinkWriterTemplate = sinkWriterTemplates.get(i);
            if (sinkWriterTemplate == null) {
                throw new IOException(
                        "Cannot register newly created table because no explicit sink writer template exists");
            }
            SinkIdentifier sinkIdentifier =
                    SinkIdentifier.of(tableIdentifier, sinkWriterTemplate.getWriterIndex());
            // A replayed CREATE (retry or restore replay) must reuse the installed writer instead
            // of creating another one. No monitor is taken for this read; see the method contract.
            if (sinkWritersWithIndex.get(i).containsKey(sinkIdentifier)) {
                continue;
            }
            SinkWriter.Context baseContext = sinkWriterTemplate.getContext();
            if (baseContext == null) {
                throw new IOException("Missing sink writer context for runtime table template");
            }
            SinkContextProxy context =
                    new SinkContextProxy(
                            sinkWriterTemplate.getWriterIndex(),
                            sinkWritersWithIndex.size(),
                            baseContext);
            SinkWriter<SeaTunnelRow, ?, ?> newWriter = null;
            SupportMultiTableSinkWriter<?> newMultiTableWriter;
            try {
                newWriter =
                        createRuntimeSinkWriter(
                                catalogTable, tableIdentifier, sinkWriterTemplate, context);
                newMultiTableWriter = (SupportMultiTableSinkWriter<?>) newWriter;
                initializeResourceManagerIfNeeded(newMultiTableWriter);
                newMultiTableWriter.setMultiTableResourceManager(resourceManager, i);
            } catch (Throwable failure) {
                // A failed setup is retried before installation. Release this attempt's writer
                // instead of leaking a connection/output format on every retry.
                if (newWriter != null) {
                    try {
                        newWriter.close();
                    } catch (Exception closeFailure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
                if (failurePolicy.continueOtherTables()) {
                    // Quarantine takes worker monitors; defer it until the barrier is released.
                    failures.add(
                            new SchemaChangeFailure(
                                    tableIdentifier, sinkIdentifier, true, failure));
                    return false;
                }
                throwAsIOException(failure);
                return false;
            }
            // Install without taking the runnable monitor: while every queue worker is parked at
            // the barrier, the dispatcher is the only thread that can touch these registries, and
            // taking runnable.get(i) here is exactly the lock/latch cycle described above.
            sinkWriters.put(sinkIdentifier, newWriter);
            sinkWritersWithIndex.get(i).put(sinkIdentifier, newWriter);
            proxyContexts.put(sinkIdentifier, context);
            sinkIdentifiersByTable
                    .computeIfAbsent(
                            tableIdentifier, key -> Collections.synchronizedList(new ArrayList<>()))
                    .add(sinkIdentifier);
            sinkWritersContext.put(sinkIdentifier, baseContext);
            runnable.get(i).registerWriterAtSchemaChangeBarrier(tableIdentifier, newWriter);
            sinkPrimaryKeys.put(tableIdentifier, newMultiTableWriter.primaryKey());
            runtimeCreatedTables.put(tableIdentifier, catalogTable);
            log.info(
                    "Registered runtime sink writer for newly created table {} on sub-writer {}",
                    tableIdentifier,
                    i);
        }
        return true;
    }

    private SinkWriter<SeaTunnelRow, ?, ?> createRuntimeSinkWriter(
            CatalogTable catalogTable,
            String tableIdentifier,
            SinkWriterTemplate sinkWriterTemplate,
            SinkContextProxy context)
            throws IOException {
        SinkWriter<SeaTunnelRow, ?, ?> newWriter;
        if (runtimeSinkWriterFactory != null) {
            newWriter = runtimeSinkWriterFactory.create(catalogTable, context);
        } else {
            SupportMultiTableSinkWriter<?> templateWriter = sinkWriterTemplate.getWriter();
            if (templateWriter == null || !templateWriter.supportsNewlyCreatedTable()) {
                throw new IOException(
                        String.format(
                                "Sink writer template does not support runtime newly created table %s",
                                tableIdentifier));
            }
            newWriter = templateWriter.createSinkWriter(catalogTable, context);
        }
        if (!(newWriter instanceof SupportMultiTableSinkWriter)) {
            IOException failure =
                    new IOException(
                            String.format(
                                    "New sink writer %s must implement SupportMultiTableSinkWriter",
                                    newWriter.getClass().getName()));
            closeRejectedRuntimeWriter(newWriter, failure);
            throw failure;
        }
        SupportMultiTableSinkWriter<?> newMultiTableWriter =
                (SupportMultiTableSinkWriter<?>) newWriter;
        if (!newMultiTableWriter.supportsNewlyCreatedTable()) {
            IOException failure =
                    new IOException(
                            String.format(
                                    "New sink writer %s does not support runtime newly created tables",
                                    newWriter.getClass().getName()));
            closeRejectedRuntimeWriter(newWriter, failure);
            throw failure;
        }
        return newWriter;
    }

    /** Releases a writer rejected before registration without masking the admission failure. */
    private void closeRejectedRuntimeWriter(
            SinkWriter<SeaTunnelRow, ?, ?> writer, IOException failure) {
        try {
            writer.close();
        } catch (Exception closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private synchronized void initializeResourceManagerIfNeeded(
            SupportMultiTableSinkWriter<?> writer) {
        if (resourceManagerInitialized) {
            return;
        }
        resourceManager =
                writer.initMultiTableResourceManager(
                        Math.max(1, sinkWriters.size() + 1), sinkWritersWithIndex.size());
        resourceManagerInitialized = true;
    }

    /**
     * Routes a row to the appropriate blocking queue for async writing.
     *
     * <p>On the first call, lazily starts all {@link MultiTableWriterRunnable} consumer threads via
     * the executor service (controlled by the {@code submitted} flag).
     *
     * <p>Row routing strategy:
     *
     * <ul>
     *   <li>If the table's primary key information is present and the primary key field value is
     *       non-null, the row is routed by {@link HashUtils#bucketIndex(int, int)} over {@code
     *       primaryKeyValue.hashCode()} and the queue count, guaranteeing that rows with the same
     *       primary key always go to the same queue for ordered delivery.
     *   <li>If the table's primary key information is present but the actual field value is {@code
     *       null}, the row is routed to queue 0.
     *   <li>If the table has no primary key or this is a single-table sink, the row is sent to a
     *       randomly selected queue for load balancing.
     *   <li>If the table's primary key metadata is missing (not initialized) in multi-table mode, a
     *       {@link RuntimeException} is thrown.
     * </ul>
     *
     * <p>If the target queue is full, blocks with 500ms timeout retries, checking for sub-sink
     * errors between attempts.
     *
     * @param element the row to write
     * @throws IOException if interrupted while waiting for queue capacity
     */
    @Override
    public void write(SeaTunnelRow element) throws IOException {
        if (element != null && element.getOptions() != null) {
            if (element.getOptions().containsKey("flush_event")
                    || element.getOptions().containsKey("schema_change_event")) {
                log.debug("Skipping schema change event row: {}", element.getOptions().keySet());
                return;
            }
        }

        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();
        String tableId = element.getTableId();
        if (failurePolicy.continueOtherTables() && isTableFailed(tableId)) {
            log.debug("Skip row for quarantined table {}", tableId);
            return;
        }
        Optional<Integer> primaryKey = tableId == null ? null : sinkPrimaryKeys.get(tableId);
        if ((primaryKey == null && sinkPrimaryKeys.size() == 1)
                || (primaryKey != null && !primaryKey.isPresent())) {
            int index = random.nextInt(blockingQueues.size());
            offerRowElement(index, element);
        } else if (primaryKey == null) {
            if (failurePolicy.continueOtherTables()) {
                handleTableFailure(
                        tableId,
                        MultiTableFailurePhase.RUNTIME_WRITE,
                        new IllegalStateException(
                                "No active sink writer found for table " + tableId));
                return;
            }
            throw new RuntimeException("multi table sink can not write table: " + tableId);
        } else {
            Object object = element.getField(primaryKey.get());
            int index = 0;
            if (object != null) {
                index = HashUtils.bucketIndex(object.hashCode(), blockingQueues.size());
            }
            offerRowElement(index, element);
        }
    }

    /**
     * Starts the queue workers exactly once before the first ordered request enters the queues.
     * Schema changes must share the same bootstrap path as row writes so the first DDL cannot
     * bypass the in-band barrier while another thread is still bringing workers online.
     */
    private synchronized void ensureQueueWorkersSubmitted() {
        if (submitted) {
            return;
        }
        runnable.forEach(executorService::submit);
        submitted = true;
    }

    /** Keeps queue insertion logic consistent for both row writes and schema-change barriers. */
    private void offerQueueElement(
            BlockingQueue<MultiTableWriterRunnable.QueueElement> queue,
            MultiTableWriterRunnable.QueueElement queueElement)
            throws IOException {
        try {
            while (!queue.offer(queueElement, 500, TimeUnit.MILLISECONDS)) {
                subSinkErrorCheck();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private void offerRowElement(int index, SeaTunnelRow element) throws IOException {
        MultiTableWriterRunnable writerRunnable = runnable.get(index);
        MultiTableWriterRunnable.QueueElement queueElement =
                writerRunnable.countedRowRequest(element);
        try {
            offerQueueElement(blockingQueues.get(index), queueElement);
        } catch (IOException | RuntimeException error) {
            writerRunnable.cancelCountedRowRequest(queueElement);
            throw error;
        }
    }

    /**
     * Captures the state of all sub-writers for the given checkpoint.
     *
     * <p>First drains all blocking queues via {@link #checkQueueRemain()} to ensure all pending
     * rows have been written. Then acquires the lock on each {@link MultiTableWriterRunnable}
     * ({@code synchronized(runnable.get(i))}) to prevent concurrent mutation while each
     * sub-writer's state is being captured.
     *
     * @param checkpointId the checkpoint identifier
     * @return a list containing a single {@link MultiTableState} with all sub-writer states
     * @throws IOException if an error occurs during state capture
     */
    @Override
    public List<MultiTableState> snapshotState(long checkpointId) throws IOException {
        checkQueueRemain();
        subSinkErrorCheck();
        List<MultiTableState> multiTableStates = new ArrayList<>();
        Map<SinkIdentifier, List<?>> snapshotStates = new HashMap<>();
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriterEntry :
                    new ArrayList<>(sinkWritersWithIndex.get(i).entrySet())) {
                synchronized (runnable.get(i)) {
                    try {
                        List states =
                                executeWithTableRetry(
                                        sinkWriterEntry.getKey().getTableIdentifier(),
                                        MultiTableFailurePhase.CHECKPOINT,
                                        () ->
                                                sinkWriterEntry
                                                        .getValue()
                                                        .snapshotState(checkpointId));
                        snapshotStates.put(sinkWriterEntry.getKey(), states);
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throwAsIOException(error);
                    } catch (Throwable error) {
                        if (failurePolicy.continueOtherTables()) {
                            handleTableFailure(
                                    sinkWriterEntry.getKey().getTableIdentifier(),
                                    MultiTableFailurePhase.CHECKPOINT,
                                    error);
                            continue;
                        }
                        throwAsIOException(error);
                    }
                }
            }
        }
        waitRuntimeTableFailuresHandled();
        subSinkErrorCheck();
        multiTableStates.add(
                new MultiTableState(
                        snapshotStates,
                        new ArrayList<>(failedTables.values()),
                        new ArrayList<>(runtimeCreatedTables.values())));
        return multiTableStates;
    }

    @Override
    public Optional<MultiTableCommitInfo> prepareCommit() throws IOException {
        return Optional.empty();
    }

    /**
     * Prepares commit info for all sub-writers in parallel.
     *
     * <p>After draining all queues via {@link #checkQueueRemain()} and checking for errors, submits
     * one task per queue to the executor service. Each task acquires the corresponding {@link
     * MultiTableWriterRunnable} lock and calls {@code prepareCommit} on every sub-writer assigned
     * to that queue. Results are aggregated into a single {@link MultiTableCommitInfo} using a
     * {@link ConcurrentHashMap}.
     *
     * <p>Blocks until all futures complete, then returns the aggregated commit info (or empty if no
     * sub-writer produced commit info).
     *
     * @param checkpointId the checkpoint identifier
     * @return commit info aggregated from all sub-writers, or empty if none
     * @throws IOException if a sub-writer fails during prepare commit
     */
    @Override
    public Optional<MultiTableCommitInfo> prepareCommit(long checkpointId) throws IOException {
        checkQueueRemain();
        subSinkErrorCheck();
        MultiTableCommitInfo multiTableCommitInfo =
                new MultiTableCommitInfo(new ConcurrentHashMap<>());
        ConcurrentMap<String, Throwable> checkpointFailures = new ConcurrentHashMap<>();
        List<Future<?>> futures = new ArrayList<>();
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            int subWriterIndex = i;
            futures.add(
                    executorService.submit(
                            () -> {
                                String fatalFailureTable = null;
                                Throwable fatalFailure = null;
                                synchronized (runnable.get(subWriterIndex)) {
                                    for (Map.Entry<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>>
                                            sinkWriterEntry :
                                                    new ArrayList<>(
                                                            sinkWritersWithIndex
                                                                    .get(subWriterIndex)
                                                                    .entrySet())) {
                                        SinkIdentifier sinkIdentifier = sinkWriterEntry.getKey();
                                        String tableId = sinkIdentifier.getTableIdentifier();
                                        if (isTableFailed(tableId)
                                                || checkpointFailures.containsKey(tableId)) {
                                            continue;
                                        }
                                        Optional<?> commit;
                                        try {
                                            SinkWriter<SeaTunnelRow, ?, ?> sinkWriter =
                                                    sinkWriterEntry.getValue();
                                            commit =
                                                    executeWithTableRetry(
                                                            tableId,
                                                            MultiTableFailurePhase.CHECKPOINT,
                                                            () ->
                                                                    sinkWriter.prepareCommit(
                                                                            checkpointId));
                                        } catch (InterruptedException error) {
                                            Thread.currentThread().interrupt();
                                            throw new RuntimeException(error);
                                        } catch (Throwable error) {
                                            if (!failurePolicy.continueOtherTables()) {
                                                throw new RuntimeException(error);
                                            }
                                            if (containsFatalRowErrorHandlingFailure(error)) {
                                                fatalFailureTable = tableId;
                                                fatalFailure = error;
                                                break;
                                            }
                                            checkpointFailures.putIfAbsent(tableId, error);
                                            continue;
                                        }
                                        commit.ifPresent(
                                                o ->
                                                        multiTableCommitInfo
                                                                .getCommitInfo()
                                                                .put(sinkIdentifier, o));
                                    }
                                }
                                if (fatalFailure != null) {
                                    handleTableFailure(
                                            fatalFailureTable,
                                            MultiTableFailurePhase.CHECKPOINT,
                                            fatalFailure);
                                }
                            }));
        }
        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        // Table isolation acquires other queue locks. Run it after the prepare tasks finish.
        checkpointFailures.forEach(
                (tableId, error) ->
                        handleTableFailure(tableId, MultiTableFailurePhase.CHECKPOINT, error));
        waitRuntimeTableFailuresHandled();
        subSinkErrorCheck();
        if (multiTableCommitInfo.getCommitInfo().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(multiTableCommitInfo);
    }

    /**
     * Aborts the prepare phase for all sub-writers.
     *
     * <p>Drains remaining queues, then iterates over all sub-writers under their respective {@link
     * MultiTableWriterRunnable} locks, calling {@code abortPrepare()} on each. Uses a
     * first-exception-wins strategy: if multiple sub-writers throw, only the first exception is
     * propagated; subsequent errors are logged.
     */
    @Override
    public void abortPrepare() {
        Throwable firstE = null;
        try {
            checkQueueRemain();
        } catch (Exception e) {
            firstE = e;
        }
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            synchronized (runnable.get(i)) {
                for (SinkWriter<SeaTunnelRow, ?, ?> sinkWriter :
                        sinkWritersWithIndex.get(i).values()) {
                    try {
                        sinkWriter.abortPrepare();
                    } catch (Throwable e) {
                        if (firstE == null) {
                            firstE = e;
                        }
                        log.error("abortPrepare error", e);
                    }
                }
            }
        }
        if (firstE != null) {
            throw new RuntimeException(firstE);
        }
    }

    /**
     * Closes this writer and releases all resources.
     *
     * <p>Signals any active timer flush round to stop, drains pending writes, and interrupts the
     * executor threads. After any in-progress table isolation finishes, each sub-writer is closed
     * under its queue lock, which also protects any in-flight flush. Finally, the shared {@link
     * MultiTableResourceManager} is closed and this method waits for the executor threads to stop.
     *
     * <p>Uses first-exception-wins error handling: if multiple sub-writers throw during close, only
     * the first exception is propagated. Resource manager close errors are logged but not
     * propagated.
     *
     * @throws IOException if shutdown reports failed tables for a batch job
     * @throws RuntimeException if shutdown fails without a batch failed-table report
     */
    @Override
    public void close() throws IOException {
        CompletableFuture<Throwable> flush = activeTimerFlush.getAndSet(TIMER_FLUSH_CLOSED);
        if (flush != null && flush != TIMER_FLUSH_CLOSED) {
            flush.complete(new IOException("Multi-table sink writer is closing"));
        }
        // The variables used in lambda expressions should be final or valid final, so they are
        // modified to arrays
        final Throwable[] firstE = {null};
        boolean failedTableReportOnly = false;
        try {
            checkQueueRemain();
        } catch (Exception e) {
            firstE[0] = e;
        }
        executorService.shutdownNow();
        if (failurePolicy.continueOtherTables()) {
            awaitTableIsolation();
        }
        for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
            synchronized (runnable.get(i)) {
                Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkIdentifierSinkWriterMap =
                        sinkWritersWithIndex.get(i);
                sinkIdentifierSinkWriterMap.forEach(
                        (identifier, sinkWriter) -> {
                            try {
                                sinkWriter.close();
                            } catch (Throwable e) {
                                if (firstE[0] == null) {
                                    firstE[0] = e;
                                }
                                log.error("close error", e);
                            }
                        });
            }
        }
        try {
            if (resourceManager != null) {
                resourceManager.close();
            }
        } catch (Throwable e) {
            log.error("close resourceManager error", e);
        }
        try {
            if (!executorService.awaitTermination(
                    EXECUTOR_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                RuntimeException timeoutException =
                        new RuntimeException(
                                String.format(
                                        "Timed out waiting %s seconds for multi-table sink writer threads to close",
                                        EXECUTOR_CLOSE_TIMEOUT_SECONDS));
                if (firstE[0] == null) {
                    firstE[0] = timeoutException;
                } else {
                    firstE[0].addSuppressed(timeoutException);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (firstE[0] == null) {
                firstE[0] = e;
            } else {
                firstE[0].addSuppressed(e);
            }
        }
        if (firstE[0] == null
                && failurePolicy.continueOtherTables()
                && jobMode == JobMode.BATCH
                && !failedTables.isEmpty()) {
            firstE[0] = getFirstFailureCause();
            failedTableReportOnly = true;
        }
        if (firstE[0] != null) {
            if (failurePolicy.continueOtherTables()
                    && jobMode == JobMode.BATCH
                    && !failedTables.isEmpty()) {
                boolean isolatedFailureReport =
                        failedTableReportOnly
                                || MultiTableFailureHelper.isIsolatedFailure(
                                        firstE[0].getMessage());
                throw new IOException(
                        isolatedFailureReport
                                ? buildIsolatedFailureSummary()
                                : buildFailureSummary(),
                        firstE[0]);
            }
            throw new RuntimeException(firstE[0]);
        }
    }

    /** Handles timer signals before and after the first runtime child registers its action. */
    void flushRuntimeWritersIfNeeded() throws Exception {
        if (proxyContexts.values().stream().anyMatch(proxy -> proxy.getFlushAction() != null)) {
            aggregatedFlush();
        }
    }

    /** Flushes the registered child writers using the shared parallel flush path. */
    void aggregatedFlush() throws Exception {
        aggregatedFlush(proxyContexts);
    }

    /**
     * Waits for table isolation started by a timer flush before closing the remaining writers.
     *
     * <p>The caller must first signal the active timer flush round to stop. The timer flush stop
     * check and {@code handleTableFailure()} hold this writer's monitor: a timer flush that passed
     * the check finishes isolation before this method returns, and a later timer flush failure
     * observes the completed round under that monitor and skips isolation. This prevents timer
     * flush isolation and shutdown from closing the same writer twice.
     *
     * <p>Other isolation entry points do not check this timer stop signal. {@link #close()}
     * separately calls {@link #checkQueueRemain()} to drain runtime writes and their failure
     * handling.
     *
     * <p>Acquiring this monitor is unbounded and uninterruptible; the executor termination timeout
     * in {@link #close()} does not cover this wait. The monitor is released before {@code close()}
     * acquires the queue locks.
     */
    private synchronized void awaitTableIsolation() {
        // Acquiring this monitor is the wait; no additional work is required.
    }

    /**
     * Drains the row queues and flushes independent queues in parallel. A successful round waits
     * for every queue. A fatal failure ends the round and prevents further child flush actions.
     *
     * @param proxyContexts map from sink identifier to its {@link SinkContextProxy}
     */
    void aggregatedFlush(Map<SinkIdentifier, SinkContextProxy> proxyContexts) throws Exception {
        checkQueueRemain();
        subSinkErrorCheck();
        // A null result means all queues succeeded. Any completed result stops new actions.
        CompletableFuture<Throwable> completion = new CompletableFuture<>();
        if (!activeTimerFlush.compareAndSet(null, completion)) {
            throw new IOException(
                    "Multi-table timer flush is already running or the writer is closing");
        }
        List<Future<?>> flushTasks = new ArrayList<>();
        boolean succeeded = false;
        try {
            if (sinkWritersWithIndex.size() == 1) {
                flushQueue(0, proxyContexts, completion);
                completion.complete(null);
            } else {
                try {
                    submitQueueFlushes(proxyContexts, completion, flushTasks);
                } catch (RejectedExecutionException error) {
                    // Closing can shut down the executor after the submit loop checks completion.
                    completion.complete(error);
                }
            }
            Throwable failure = completion.get();
            if (failure instanceof Exception) {
                throw (Exception) failure;
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            if (failure != null) {
                throw new ExecutionException(failure);
            }
            succeeded = true;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw error;
        } finally {
            if (!succeeded) {
                completion.cancel(false);
                flushTasks.forEach(task -> task.cancel(true));
            }
            activeTimerFlush.compareAndSet(completion, null);
        }
    }

    private void submitQueueFlushes(
            Map<SinkIdentifier, SinkContextProxy> proxyContexts,
            CompletableFuture<Throwable> completion,
            List<Future<?>> flushTasks) {
        int queueCount = sinkWritersWithIndex.size();
        AtomicInteger remainingQueues = new AtomicInteger(queueCount);
        for (int i = 0; i < queueCount && !completion.isDone(); i++) {
            int queueIndex = i;
            flushTasks.add(
                    executorService.submit(
                            () -> {
                                try {
                                    flushQueue(queueIndex, proxyContexts, completion);
                                    if (remainingQueues.decrementAndGet() == 0) {
                                        completion.complete(null);
                                    }
                                } catch (Throwable error) {
                                    if (!completion.complete(error)) {
                                        log.warn(
                                                "Timer flush task for queue {} failed after the round ended",
                                                queueIndex,
                                                error);
                                    }
                                }
                            }));
        }
    }

    private void flushQueue(
            int queueIndex,
            Map<SinkIdentifier, SinkContextProxy> proxyContexts,
            CompletableFuture<Throwable> completion) {
        MultiTableWriterRunnable writerRunnable = runnable.get(queueIndex);
        for (SinkIdentifier id : sinkWritersWithIndex.get(queueIndex).keySet()) {
            try {
                synchronized (writerRunnable) {
                    if (completion.isDone()) {
                        return;
                    }
                    if (isTableFailed(id.getTableIdentifier())) {
                        continue;
                    }
                    SinkContextProxy proxy = proxyContexts.get(id);
                    RunnableWithException flushAction =
                            proxy == null ? null : proxy.getFlushAction();
                    if (flushAction != null) {
                        flushAction.run();
                    }
                }
            } catch (Throwable error) {
                if (error instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                } else if (error instanceof Exception && failurePolicy.continueOtherTables()) {
                    // Keep this catch outside the queue monitor: isolation takes every queue lock.
                    // Holding ours while acquiring the writer monitor risks a lock-order cycle.
                    // Hold the writer monitor across the stop check and handleTableFailure(), so
                    // close() cannot acquire it via awaitTableIsolation() between them.
                    synchronized (this) {
                        if (!completion.isDone()) {
                            handleTableFailure(
                                    id.getTableIdentifier(),
                                    MultiTableFailurePhase.TIMER_FLUSH,
                                    error);
                            continue;
                        }
                    }
                }
                if (!completion.complete(error)) {
                    log.warn(
                            "Timer flush failed for table {} in queue {} after the round ended",
                            id.getTableIdentifier(),
                            queueIndex,
                            error);
                }
                return;
            }
        }
    }

    /**
     * Busy-waits until all blocking queues are fully drained.
     *
     * <p>Polls each queue every 100 milliseconds, checking for sub-sink errors between iterations
     * via {@link #subSinkErrorCheck()}. This must complete before any lock-protected state
     * operations ({@link #snapshotState(long)}, {@link #prepareCommit(long)}) to ensure all
     * enqueued rows have been consumed by the writer threads.
     */
    private void checkQueueRemain() throws IOException {
        try {
            while (hasPendingRuntimeWrites()) {
                Thread.sleep(100);
                subSinkErrorCheck();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
    }

    private boolean hasPendingRuntimeWrites() {
        for (BlockingQueue<MultiTableWriterRunnable.QueueElement> blockingQueue : blockingQueues) {
            if (!blockingQueue.isEmpty()) {
                return true;
            }
        }
        for (MultiTableWriterRunnable writerRunnable : runnable) {
            if (writerRunnable.hasPendingRowRequests()
                    || writerRunnable.isProcessingRow()
                    || writerRunnable.isHandlingTableFailure()) {
                return true;
            }
        }
        return false;
    }

    private void handleRuntimeTableFailure(String tableId, Throwable error) {
        if (failurePolicy.continueOtherTables()) {
            handleTableFailure(tableId, MultiTableFailurePhase.RUNTIME_WRITE, error);
            return;
        }
        fatalTableId = tableId;
        fatalThrowable = error;
    }

    private synchronized void handleTableFailure(
            String tableId, MultiTableFailurePhase phase, Throwable error) {
        if (containsFatalRowErrorHandlingFailure(error)) {
            fatalTableId = tableId;
            fatalThrowable = error;
            throw new RuntimeException(error);
        }
        if (tableId == null || tableId.trim().isEmpty()) {
            fatalTableId = tableId;
            fatalThrowable = error;
            return;
        }
        if (failedTables.containsKey(tableId)) {
            return;
        }
        MultiTableFailedTable failedTable =
                MultiTableFailureHelper.buildFailedTable(tableId, phase, "MultiTableSink", error);
        registerFailedTable(failedTable, true);
    }

    private <T> T executeWithTableRetry(
            String tableId, MultiTableFailurePhase phase, TableOperation<T> operation)
            throws Throwable {
        int retriedTimes = 0;
        while (true) {
            try {
                return operation.execute();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw error;
            } catch (Throwable error) {
                if (containsFatalRowErrorHandlingFailure(error)
                        || !failurePolicy.continueOtherTables()
                        || retriedTimes >= tableRetryTimes) {
                    throw error;
                }
                retriedTimes++;
                log.warn(
                        "Retry multi-table sink operation for table {} in phase {}, attempt {}/{}",
                        tableId,
                        phase,
                        retriedTimes,
                        tableRetryTimes,
                        error);
                waitBeforeTableRetry();
            }
        }
    }

    private boolean containsFatalRowErrorHandlingFailure(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof RowErrorHandlingFatalException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private void waitBeforeTableRetry() throws InterruptedException {
        if (tableRetryIntervalSeconds <= 0) {
            return;
        }
        try {
            TimeUnit.SECONDS.sleep(tableRetryIntervalSeconds);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw error;
        }
    }

    private void waitRuntimeTableFailuresHandled() {
        try {
            boolean handlingFailure = true;
            while (handlingFailure) {
                handlingFailure = false;
                for (MultiTableWriterRunnable writerRunnable : runnable) {
                    if (writerRunnable.isHandlingTableFailure()) {
                        handlingFailure = true;
                        break;
                    }
                }
                if (handlingFailure) {
                    Thread.sleep(10);
                }
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(error);
        }
    }

    private boolean isTableFailed(String tableId) {
        return tableId != null && failedTables.containsKey(tableId);
    }

    private Throwable getFirstFailureCause() {
        return failedTables.values().stream()
                .map(MultiTableFailedTable::getCause)
                .filter(cause -> cause != null)
                .findFirst()
                .orElseGet(
                        () ->
                                fatalThrowable != null
                                        ? fatalThrowable
                                        : new IllegalStateException(buildFailureSummary()));
    }

    private String buildFailureSummary() {
        List<MultiTableFailedTable> failures =
                failedTables.values().stream()
                        .sorted(
                                (left, right) ->
                                        left.getTablePath().compareTo(right.getTablePath()))
                        .collect(Collectors.toList());
        String title =
                fatalTableId == null
                        ? "Failed tables were isolated in multi-table sink."
                        : String.format(
                                "Failed table '%s' caused multi-table sink to abort.",
                                fatalTableId);
        return MultiTableFailureHelper.formatFailedTableSummary(title, failures);
    }

    private String buildIsolatedFailureSummary() {
        return MultiTableFailureHelper.withIsolatedFailureMarker(buildFailureSummary());
    }

    private void throwAsIOException(Throwable error) throws IOException {
        if (error instanceof IOException) {
            throw (IOException) error;
        }
        if (error instanceof RuntimeException) {
            throw (RuntimeException) error;
        }
        throw new IOException(error);
    }

    private void registerInitialFailedTables(
            Collection<MultiTableFailedTable> initialFailedTables) {
        if (initialFailedTables == null || initialFailedTables.isEmpty()) {
            return;
        }
        initialFailedTables.forEach(failedTable -> registerFailedTable(failedTable, false));
    }

    private synchronized void registerFailedTable(
            MultiTableFailedTable failedTable, boolean printLog) {
        String tableId = failedTable.getTablePath();
        if (tableId == null || tableId.trim().isEmpty() || failedTables.containsKey(tableId)) {
            return;
        }
        failedTables.put(tableId, failedTable);
        if (printLog) {
            log.warn(
                    "Quarantine failed table in multi-table sink: {}",
                    MultiTableFailureHelper.formatFailedTableLine(failedTable),
                    failedTable.getCause());
        }
        removeTableWriters(tableId);
    }

    private void removeTableWriters(String tableId) {
        List<SinkIdentifier> sinkIdentifiers =
                sinkIdentifiersByTable.getOrDefault(tableId, Collections.emptyList());
        for (SinkIdentifier sinkIdentifier : sinkIdentifiers) {
            for (int i = 0; i < sinkWritersWithIndex.size(); i++) {
                synchronized (runnable.get(i)) {
                    SinkWriter<SeaTunnelRow, ?, ?> writer =
                            sinkWritersWithIndex.get(i).get(sinkIdentifier);
                    if (writer != null) {
                        try {
                            writer.close();
                        } catch (Throwable closeError) {
                            log.warn(
                                    "Close quarantined writer failed for table {}, remove it anyway.",
                                    tableId,
                                    closeError);
                        }
                    }
                    sinkWritersWithIndex.get(i).remove(sinkIdentifier);
                    runnable.get(i).removeTableWriter(tableId);
                }
            }
            sinkWriters.remove(sinkIdentifier);
            proxyContexts.remove(sinkIdentifier);
        }
        sinkPrimaryKeys.remove(tableId);
        runtimeCreatedTables.remove(tableId);
    }

    /** Creation template retained independently from the current per-table writer registry. */
    static class SinkWriterTemplate {
        private final SupportMultiTableSinkWriter<?> writer;
        private final SinkWriter.Context context;
        private final int writerIndex;

        SinkWriterTemplate(
                SupportMultiTableSinkWriter<?> writer,
                SinkWriter.Context context,
                int writerIndex) {
            this.writer = writer;
            this.context = context;
            this.writerIndex = writerIndex;
        }

        SupportMultiTableSinkWriter<?> getWriter() {
            return writer;
        }

        SinkWriter.Context getContext() {
            return context;
        }

        int getWriterIndex() {
            return writerIndex;
        }
    }

    /**
     * Creates runtime sink writers while remaining serializable with the enclosing multi-table
     * sink.
     *
     * <p>Sink actions cross the engine serialization boundary before reaching workers, so a factory
     * implementation must not introduce a non-serializable callback into that object graph.
     */
    @FunctionalInterface
    interface RuntimeSinkWriterFactory extends Serializable {
        SinkWriter<SeaTunnelRow, ?, ?> create(CatalogTable catalogTable, SinkWriter.Context context)
                throws IOException;

        /**
         * Restores a runtime-created writer from checkpoint state.
         *
         * <p>The default preserves existing factory implementations that only support fresh writer
         * creation.
         */
        default SinkWriter<SeaTunnelRow, ?, ?> restore(
                CatalogTable catalogTable, SinkWriter.Context context, List<?> states)
                throws IOException {
            return create(catalogTable, context);
        }

        /**
         * Whether the resolved sink factory supports tables discovered after job submission.
         *
         * <p>The default keeps explicit in-process factories source-compatible. Production
         * factories must override this method with a connector capability check.
         */
        default boolean supportsNewlyCreatedTable() throws IOException {
            return true;
        }

        /** Describes the resolved sink in capability errors. */
        default String sinkType() {
            return "in-process runtime sink factory";
        }
    }

    @FunctionalInterface
    private interface TableOperation<T> {
        T execute() throws Throwable;
    }

    /**
     * Carries deferred failure handling details so continue-other-tables mode can quarantine
     * failing sub-writers after the shared queue-freeze scope has been released.
     */
    private static class SchemaChangeFailure {

        private final String tableId;
        private final SinkIdentifier target;
        private final boolean registration;
        private final Throwable error;

        private SchemaChangeFailure(
                String tableId, SinkIdentifier target, boolean registration, Throwable error) {
            this.tableId = tableId;
            this.target = target;
            this.registration = registration;
            this.error = error;
        }

        public String getTableId() {
            return tableId;
        }

        public Throwable getError() {
            return error;
        }
    }
}
