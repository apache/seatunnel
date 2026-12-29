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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;
import org.apache.seatunnel.engine.common.config.server.QueueType;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeMode;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeSelection;
import org.apache.seatunnel.engine.common.runtime.source.ManagedSourceRuntimeSelector;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.actions.TransformChainAction;
import org.apache.seatunnel.engine.core.dag.actions.TransformChainConfig;
import org.apache.seatunnel.engine.core.dag.internal.IntermediateQueue;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.dag.execution.ExecutionEdge;
import org.apache.seatunnel.engine.server.dag.execution.ExecutionPlan;
import org.apache.seatunnel.engine.server.dag.execution.Pipeline;
import org.apache.seatunnel.engine.server.dag.physical.config.FlowConfig;
import org.apache.seatunnel.engine.server.dag.physical.config.IntermediateQueueConfig;
import org.apache.seatunnel.engine.server.dag.physical.config.SinkConfig;
import org.apache.seatunnel.engine.server.dag.physical.config.SourceConfig;
import org.apache.seatunnel.engine.server.dag.physical.flow.Flow;
import org.apache.seatunnel.engine.server.dag.physical.flow.IntermediateExecutionFlow;
import org.apache.seatunnel.engine.server.dag.physical.flow.PhysicalExecutionFlow;
import org.apache.seatunnel.engine.server.dag.physical.flow.UnknownFlowException;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.observability.ObservabilityConfig;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.SourceSplitEnumeratorTask;
import org.apache.seatunnel.engine.server.task.TransformSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.group.TaskGroupWithIntermediateBlockingQueue;
import org.apache.seatunnel.engine.server.task.group.TaskGroupWithIntermediateDisruptor;
import org.apache.seatunnel.engine.server.utils.JobCheckpointUtils;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.engine.common.config.server.QueueType.BLOCKINGQUEUE;

@Slf4j
public class PhysicalPlanGenerator {

    private final List<Pipeline> pipelines;

    private final IdGenerator taskGroupIdGenerator = new IdGenerator();

    private final JobImmutableInformation jobImmutableInformation;

    private final long initializationTimestamp;

    private final ExecutorService executorService;

    private final ClassLoaderService classLoaderService;

    private final NodeEngine nodeEngine;

    private final FlakeIdGenerator flakeIdGenerator;

    /** Save the enumerator task ID corresponding to source */
    private final Map<SourceAction<?, ?, ?>, TaskLocation> enumeratorTaskIDMap = new HashMap<>();
    /** Save the committer task ID corresponding to sink */
    private final Map<SinkAction<?, ?, ?, ?>, TaskLocation> committerTaskIDMap = new HashMap<>();

    /** All task locations of the pipeline. */
    private final Set<TaskLocation> pipelineTasks;

    /** All starting task ids of a pipeline. */
    private final Set<TaskLocation> startingTasks;

    /**
     * <br>
     * key: the subtask locations; <br>
     * value: all actions in this subtask; f0: action state key, f1: action index;
     */
    private final Map<TaskLocation, Set<Tuple2<ActionStateKey, Integer>>> subtaskActions;

    private final IMap<Object, Object> runningJobStateIMap;

    private final IMap<Object, Object> runningJobStateTimestampsIMap;

    private final QueueType queueType;

    private final ObservabilityConfig observabilityConfig;
    private final ManagedSourceRuntimeConfig managedSourceRuntimeConfig;
    private final String sourceRuntimeMode;
    private final ThreadShareMode taskExecutionThreadShareMode;
    private final Map<SourceAction<?, ?, ?>, ManagedSourceRuntimeSelection>
            managedSourceSelections = new HashMap<>();

    public PhysicalPlanGenerator(
            @NonNull ExecutionPlan executionPlan,
            @NonNull NodeEngine nodeEngine,
            @NonNull JobImmutableInformation jobImmutableInformation,
            long initializationTimestamp,
            @NonNull ExecutorService executorService,
            @NonNull ClassLoaderService classLoaderService,
            @NonNull FlakeIdGenerator flakeIdGenerator,
            @NonNull IMap runningJobStateIMap,
            @NonNull IMap runningJobStateTimestampsIMap,
            @NonNull QueueType queueType,
            @NonNull EngineConfig engineConfig) {
        this.pipelines = executionPlan.getPipelines();
        this.nodeEngine = nodeEngine;
        this.jobImmutableInformation = jobImmutableInformation;
        this.initializationTimestamp = initializationTimestamp;
        this.executorService = executorService;
        this.classLoaderService = classLoaderService;
        this.flakeIdGenerator = flakeIdGenerator;
        // the checkpoint of a pipeline
        this.pipelineTasks = new HashSet<>();
        this.startingTasks = new HashSet<>();
        this.subtaskActions = new HashMap<>();
        this.runningJobStateIMap = runningJobStateIMap;
        this.runningJobStateTimestampsIMap = runningJobStateTimestampsIMap;
        this.queueType = queueType;
        this.managedSourceRuntimeConfig = engineConfig.getManagedSourceRuntimeConfig();
        this.sourceRuntimeMode =
                ReadonlyConfig.fromMap(jobImmutableInformation.getJobConfig().getEnvOptions())
                        .get(EnvCommonOptions.SOURCE_RUNTIME_MODE);
        this.taskExecutionThreadShareMode = engineConfig.getTaskExecutionThreadShareMode();
        this.observabilityConfig =
                ObservabilityConfig.fromEnvOptions(
                        jobImmutableInformation.getJobConfig().getEnvOptions());
    }

    public Tuple2<PhysicalPlan, Map<Integer, CheckpointPlan>> generate() {
        Map<String, String> tagFilter =
                (Map<String, String>)
                        jobImmutableInformation
                                .getJobConfig()
                                .getEnvOptions()
                                .get(EnvCommonOptions.NODE_TAG_FILTER.key());
        CopyOnWriteArrayList<PassiveCompletableFuture<PipelineStatus>>
                waitForCompleteBySubPlanList = new CopyOnWriteArrayList<>();

        List<Pipeline> unclosedPipelines = new ArrayList<>();
        for (Pipeline pipeline : this.pipelines) {
            PipelineLocation pipelineLocation =
                    new PipelineLocation(jobImmutableInformation.getJobId(), pipeline.getId());
            PipelineStatus pipelineStatus =
                    (PipelineStatus) runningJobStateIMap.get(pipelineLocation);
            if (jobImmutableInformation.isRestoreJob()
                    || !PipelineStatus.FINISHED.equals(pipelineStatus)) {
                unclosedPipelines.add(pipeline);
            }
        }

        Map<Integer, CheckpointPlan> checkpointPlans = new HashMap<>();
        final int totalPipelineNum = unclosedPipelines.size();
        Stream<SubPlan> subPlanStream =
                unclosedPipelines.stream()
                        .map(
                                pipeline -> {
                                    this.pipelineTasks.clear();
                                    this.startingTasks.clear();
                                    this.subtaskActions.clear();
                                    final int pipelineId = pipeline.getId();
                                    final List<ExecutionEdge> edges = pipeline.getEdges();

                                    List<SourceAction<?, ?, ?>> sources = findSourceAction(edges);

                                    List<PhysicalVertex> coordinatorVertexList =
                                            getEnumeratorTask(
                                                    sources, pipelineId, totalPipelineNum);
                                    coordinatorVertexList.addAll(
                                            getCommitterTask(edges, pipelineId, totalPipelineNum));

                                    List<PhysicalVertex> physicalVertexList =
                                            getSourceTask(
                                                    edges, sources, pipelineId, totalPipelineNum);

                                    CompletableFuture<PipelineStatus> pipelineFuture =
                                            new CompletableFuture<>();
                                    waitForCompleteBySubPlanList.add(
                                            new PassiveCompletableFuture<>(pipelineFuture));

                                    checkpointPlans.put(
                                            pipelineId,
                                            CheckpointPlan.builder()
                                                    .pipelineId(pipelineId)
                                                    .pipelineSubtasks(pipelineTasks)
                                                    .startingSubtasks(startingTasks)
                                                    .pipelineActions(pipeline.getActions())
                                                    .subtaskActions(subtaskActions)
                                                    .build());
                                    return new SubPlan(
                                            pipelineId,
                                            totalPipelineNum,
                                            initializationTimestamp,
                                            physicalVertexList,
                                            coordinatorVertexList,
                                            jobImmutableInformation,
                                            executorService,
                                            runningJobStateIMap,
                                            runningJobStateTimestampsIMap,
                                            tagFilter);
                                });

        PhysicalPlan physicalPlan =
                new PhysicalPlan(
                        subPlanStream.collect(Collectors.toList()),
                        executorService,
                        jobImmutableInformation,
                        initializationTimestamp,
                        runningJobStateIMap,
                        runningJobStateTimestampsIMap);
        return Tuple2.tuple2(physicalPlan, checkpointPlans);
    }

    private List<SourceAction<?, ?, ?>> findSourceAction(List<ExecutionEdge> edges) {
        return edges.stream()
                .filter(s -> s.getLeftVertex().getAction() instanceof SourceAction)
                .map(s -> (SourceAction<?, ?, ?>) s.getLeftVertex().getAction())
                .distinct()
                .collect(Collectors.toList());
    }

    private List<PhysicalVertex> getCommitterTask(
            List<ExecutionEdge> edges, int pipelineIndex, int totalPipelineNum) {
        AtomicInteger atomicInteger = new AtomicInteger(-1);
        List<ExecutionEdge> collect =
                edges.stream()
                        .filter(s -> s.getRightVertex().getAction() instanceof SinkAction)
                        .collect(Collectors.toList());

        return collect.stream()
                .map(s -> (SinkAction<?, ?, ?, ?>) s.getRightVertex().getAction())
                .map(
                        sinkAction -> {
                            Optional<? extends SinkAggregatedCommitter<?, ?>>
                                    sinkAggregatedCommitter;
                            ClassLoader appClassLoader =
                                    Thread.currentThread().getContextClassLoader();
                            try {
                                ClassLoader classLoader =
                                        classLoaderService.getClassLoader(
                                                jobImmutableInformation.getJobId(),
                                                sinkAction.getJarUrls());
                                Thread.currentThread().setContextClassLoader(classLoader);
                                sinkAggregatedCommitter =
                                        sinkAction.getSink().createAggregatedCommitter();
                            } catch (IOException e) {
                                throw new RuntimeException(e);
                            } finally {
                                Thread.currentThread().setContextClassLoader(appClassLoader);
                                classLoaderService.releaseClassLoader(
                                        jobImmutableInformation.getJobId(),
                                        sinkAction.getJarUrls());
                            }
                            // if sinkAggregatedCommitter is empty, don't create task.
                            if (sinkAggregatedCommitter.isPresent()) {
                                long taskGroupID = taskGroupIdGenerator.getNextId();
                                TaskGroupLocation taskGroupLocation =
                                        new TaskGroupLocation(
                                                jobImmutableInformation.getJobId(),
                                                pipelineIndex,
                                                taskGroupID);
                                TaskLocation taskLocation =
                                        new TaskLocation(taskGroupLocation, 0, 0);
                                SinkAggregatedCommitterTask<?, ?> t =
                                        new SinkAggregatedCommitterTask(
                                                jobImmutableInformation.getJobId(),
                                                taskLocation,
                                                sinkAction,
                                                sinkAggregatedCommitter.get());
                                committerTaskIDMap.put(sinkAction, taskLocation);

                                // checkpoint
                                pipelineTasks.add(taskLocation);
                                subtaskActions.put(
                                        taskLocation,
                                        Collections.singleton(
                                                Tuple2.tuple2(ActionStateKey.of(sinkAction), -1)));

                                return new PhysicalVertex(
                                        atomicInteger.incrementAndGet(),
                                        collect.size(),
                                        new TaskGroupDefaultImpl(
                                                taskGroupLocation,
                                                sinkAction.getName() + "-AggregatedCommitterTask",
                                                Lists.newArrayList(t)),
                                        flakeIdGenerator,
                                        pipelineIndex,
                                        totalPipelineNum,
                                        Collections.singletonList(sinkAction.getJarUrls()),
                                        Collections.singletonList(
                                                sinkAction.getConnectorJarIdentifiers()),
                                        jobImmutableInformation,
                                        initializationTimestamp,
                                        nodeEngine,
                                        runningJobStateIMap,
                                        runningJobStateTimestampsIMap);
                            } else {
                                return null;
                            }
                        })
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    private List<PhysicalVertex> getEnumeratorTask(
            List<SourceAction<?, ?, ?>> sources, int pipelineIndex, int totalPipelineNum) {
        AtomicInteger atomicInteger = new AtomicInteger(-1);

        return sources.stream()
                .map(
                        sourceAction -> {
                            long taskGroupID = taskGroupIdGenerator.getNextId();
                            TaskGroupLocation taskGroupLocation =
                                    new TaskGroupLocation(
                                            jobImmutableInformation.getJobId(),
                                            pipelineIndex,
                                            taskGroupID);
                            TaskLocation taskLocation = new TaskLocation(taskGroupLocation, 0, 0);
                            SourceSplitEnumeratorTask<?> t =
                                    new SourceSplitEnumeratorTask<>(
                                            jobImmutableInformation.getJobId(),
                                            taskLocation,
                                            sourceAction,
                                            managedSourceSelection(sourceAction));
                            // checkpoint
                            pipelineTasks.add(taskLocation);
                            startingTasks.add(taskLocation);
                            subtaskActions.put(
                                    taskLocation,
                                    Collections.singleton(
                                            Tuple2.tuple2(ActionStateKey.of(sourceAction), -1)));
                            enumeratorTaskIDMap.put(sourceAction, taskLocation);

                            return new PhysicalVertex(
                                    atomicInteger.incrementAndGet(),
                                    sources.size(),
                                    new TaskGroupDefaultImpl(
                                            taskGroupLocation,
                                            sourceAction.getName() + "-SplitEnumerator",
                                            Lists.newArrayList(t)),
                                    flakeIdGenerator,
                                    pipelineIndex,
                                    totalPipelineNum,
                                    Collections.singletonList(t.getJarsUrl()),
                                    Collections.singletonList(t.getConnectorPluginJars()),
                                    jobImmutableInformation,
                                    initializationTimestamp,
                                    nodeEngine,
                                    runningJobStateIMap,
                                    runningJobStateTimestampsIMap);
                        })
                .collect(Collectors.toList());
    }

    private List<PhysicalVertex> getSourceTask(
            List<ExecutionEdge> edges,
            List<SourceAction<?, ?, ?>> sources,
            int pipelineIndex,
            int totalPipelineNum) {
        return sources.stream()
                .map(s -> new PhysicalExecutionFlow(s, getNextWrapper(edges, s)))
                .flatMap(
                        flow -> {
                            List<PhysicalVertex> t = new ArrayList<>();
                            List<Flow> flows = new ArrayList<>(Collections.singletonList(flow));
                            if (observabilityConfig.isEnabled()
                                    && !observabilityConfig.getAsyncBoundaries().isEmpty()) {
                                // Split async boundaries across the whole flow graph. Note that
                                // splitAsyncBoundaryFromFlow() uses an "intermediateFlow +
                                // intermediateFlowQuote" pattern (producer/consumer side), so
                                // newly created quote flows are not reachable from the original
                                // root by recursion. We must iterate over the growing flow list
                                // to apply boundaries in deeper segments.
                                int idx = 0;
                                while (idx < flows.size()) {
                                    flows.addAll(splitAsyncBoundaryFromFlow(flows.get(idx++)));
                                }
                            }
                            // Keep the legacy sink split regardless of realtime observability.
                            // Do not gate the legacy split on `split_sink_io`; otherwise enabling
                            // observability without that flag would move Source and Sink back into
                            // one thread.
                            List<Flow> sinkSplitRoots = new ArrayList<>(flows);
                            for (Flow root : sinkSplitRoots) {
                                flows.addAll(splitSinkFromFlow(root));
                            }
                            for (int i = 0; i < flow.getAction().getParallelism(); i++) {
                                long taskGroupId = taskGroupIdGenerator.getNextId();
                                int finalParallelismIndex = i;
                                TaskGroupLocation taskGroupLocation =
                                        new TaskGroupLocation(
                                                jobImmutableInformation.getJobId(),
                                                pipelineIndex,
                                                taskGroupId);
                                AtomicInteger taskInTaskGroupIndex = new AtomicInteger(0);
                                List<SeaTunnelTask> taskList =
                                        flows.stream()
                                                .map(
                                                        f -> {
                                                            setFlowConfig(f);
                                                            final TaskLocation taskLocation =
                                                                    new TaskLocation(
                                                                            taskGroupLocation,
                                                                            taskInTaskGroupIndex
                                                                                    .getAndIncrement(),
                                                                            finalParallelismIndex);
                                                            if (f
                                                                    instanceof
                                                                    PhysicalExecutionFlow) {
                                                                return new SourceSeaTunnelTask<>(
                                                                        jobImmutableInformation
                                                                                .getJobId(),
                                                                        taskLocation,
                                                                        finalParallelismIndex,
                                                                        (PhysicalExecutionFlow<
                                                                                        SourceAction,
                                                                                        SourceConfig>)
                                                                                f,
                                                                        jobImmutableInformation
                                                                                .getJobConfig()
                                                                                .getEnvOptions());
                                                            } else {
                                                                return new TransformSeaTunnelTask(
                                                                        jobImmutableInformation
                                                                                .getJobId(),
                                                                        taskLocation,
                                                                        finalParallelismIndex,
                                                                        f,
                                                                        jobImmutableInformation
                                                                                .getJobConfig()
                                                                                .getEnvOptions());
                                                            }
                                                        })
                                                .peek(this::fillCheckpointPlan)
                                                .collect(Collectors.toList());
                                List<Set<URL>> jars =
                                        taskList.stream()
                                                .map(SeaTunnelTask::getJarsUrl)
                                                .collect(Collectors.toList());

                                List<Set<ConnectorJarIdentifier>> jarIdentifiers =
                                        taskList.stream()
                                                .map(SeaTunnelTask::getConnectorPluginJars)
                                                .collect(Collectors.toList());

                                if (taskList.stream()
                                        .anyMatch(TransformSeaTunnelTask.class::isInstance)) {
                                    // contains IntermediateExecutionFlow in task group
                                    TaskGroupDefaultImpl taskGroup;
                                    if (queueType.equals(BLOCKINGQUEUE)) {
                                        taskGroup =
                                                new TaskGroupWithIntermediateBlockingQueue(
                                                        taskGroupLocation,
                                                        flow.getAction().getName() + "-SourceTask",
                                                        taskList.stream()
                                                                .map(task -> (Task) task)
                                                                .collect(Collectors.toList()));
                                    } else {
                                        taskGroup =
                                                new TaskGroupWithIntermediateDisruptor(
                                                        taskGroupLocation,
                                                        flow.getAction().getName() + "-SourceTask",
                                                        taskList.stream()
                                                                .map(task -> (Task) task)
                                                                .collect(Collectors.toList()));
                                    }
                                    t.add(
                                            new PhysicalVertex(
                                                    i,
                                                    flow.getAction().getParallelism(),
                                                    taskGroup,
                                                    flakeIdGenerator,
                                                    pipelineIndex,
                                                    totalPipelineNum,
                                                    jars,
                                                    jarIdentifiers,
                                                    jobImmutableInformation,
                                                    initializationTimestamp,
                                                    nodeEngine,
                                                    runningJobStateIMap,
                                                    runningJobStateTimestampsIMap));
                                } else {
                                    t.add(
                                            new PhysicalVertex(
                                                    i,
                                                    flow.getAction().getParallelism(),
                                                    new TaskGroupDefaultImpl(
                                                            taskGroupLocation,
                                                            flow.getAction().getName()
                                                                    + "-SourceTask",
                                                            taskList.stream()
                                                                    .map(task -> (Task) task)
                                                                    .collect(Collectors.toList())),
                                                    flakeIdGenerator,
                                                    pipelineIndex,
                                                    totalPipelineNum,
                                                    jars,
                                                    jarIdentifiers,
                                                    jobImmutableInformation,
                                                    initializationTimestamp,
                                                    nodeEngine,
                                                    runningJobStateIMap,
                                                    runningJobStateTimestampsIMap));
                                }
                            }
                            return t.stream();
                        })
                .collect(Collectors.toList());
    }

    private void fillCheckpointPlan(SeaTunnelTask task) {
        pipelineTasks.add(task.getTaskLocation());
        subtaskActions.put(
                task.getTaskLocation(),
                task.getActionStateKeys().stream()
                        .map(
                                stateKey ->
                                        Tuple2.tuple2(
                                                stateKey, task.getTaskLocation().getTaskIndex()))
                        .collect(Collectors.toSet()));
    }

    /**
     * set config for flow, some flow should have config support for execute on task.
     *
     * @param f flow
     */
    @SuppressWarnings("unchecked")
    private void setFlowConfig(Flow f) {

        if (f instanceof PhysicalExecutionFlow) {
            PhysicalExecutionFlow<?, FlowConfig> flow = (PhysicalExecutionFlow<?, FlowConfig>) f;
            if (flow.getAction() instanceof SourceAction) {
                SourceConfig config = new SourceConfig();
                config.setEnumeratorTask(
                        enumeratorTaskIDMap.get((SourceAction<?, ?, ?>) flow.getAction()));
                ManagedSourceRuntimeSelection selection =
                        managedSourceSelection((SourceAction<?, ?, ?>) flow.getAction());
                config.setRuntimeMode(selection.getMode());
                config.setRuntimeProtocolVersion(selection.getRuntimeProtocolVersion());
                config.setConnectorStateVersion(selection.getConnectorStateVersion());
                config.setCapabilityDigest(selection.getCapabilityDigest());
                config.setCheckpointEnabled(selection.isCheckpointEnabled());
                flow.setConfig(config);
            } else if (flow.getAction() instanceof SinkAction) {
                SinkConfig config = new SinkConfig();
                if (committerTaskIDMap.containsKey((SinkAction<?, ?, ?, ?>) flow.getAction())) {
                    config.setContainCommitter(true);
                    config.setCommitterTask(
                            committerTaskIDMap.get((SinkAction<?, ?, ?, ?>) flow.getAction()));
                }
                flow.setConfig(config);
            }
        } else if (f instanceof IntermediateExecutionFlow) {
            ((IntermediateExecutionFlow<IntermediateQueueConfig>) f)
                    .setConfig(
                            new IntermediateQueueConfig(
                                    ((IntermediateExecutionFlow<?>) f).getQueue().getId(),
                                    ((IntermediateExecutionFlow<?>) f).getQueue().getCapacity()));
        } else {
            throw new UnknownFlowException(f);
        }

        if (!f.getNext().isEmpty()) {
            f.getNext().forEach(this::setFlowConfig);
        }
    }

    private ManagedSourceRuntimeSelection managedSourceSelection(
            SourceAction<?, ?, ?> sourceAction) {
        return managedSourceSelections.computeIfAbsent(
                sourceAction,
                action -> {
                    ManagedSourceRuntimeSelection selection =
                            ManagedSourceRuntimeSelector.select(
                                            action.getSource(),
                                            managedSourceRuntimeConfig,
                                            sourceRuntimeMode)
                                    .withCheckpointEnabled(
                                            JobCheckpointUtils.isCheckpointEnabled(
                                                    jobImmutableInformation.getJobConfig()));
                    ManagedSourceRuntimeSelector.requireOwnedTaskThread(
                            selection, taskExecutionThreadShareMode, action.getName());
                    // The execution lane is decided once, here, and then persisted with the
                    // physical plan. Log it so operators can tell from the job log which lane a
                    // Source actually entered instead of inferring it from the cluster config.
                    if (selection.getMode() != ManagedSourceRuntimeMode.LEGACY) {
                        log.info(
                                "Source {} selected the managed Source runtime lane {}, protocol={}, capabilityDigest={}",
                                action.getName(),
                                selection.getMode(),
                                selection.getRuntimeProtocolVersion(),
                                selection.getCapabilityDigest());
                    }
                    return selection;
                });
    }

    /**
     * Use Java Queue to split flow which source to sink without partition transform
     *
     * @param flow need to be split flow
     * @return flows after split
     */
    private static List<Flow> splitSinkFromFlow(Flow flow) {
        // Only split when the producer is a normal PhysicalExecutionFlow. If the producer itself is
        // an IntermediateExecutionFlow (queue), the sink is already isolated and must not be
        // wrapped again; otherwise it may keep inserting nested queues.
        boolean allowDirectSinkSplit = flow instanceof PhysicalExecutionFlow;
        List<PhysicalExecutionFlow<?, ?>> sinkFlows =
                allowDirectSinkSplit
                        ? flow.getNext().stream()
                                .filter(f -> f instanceof PhysicalExecutionFlow)
                                .map(f -> (PhysicalExecutionFlow<?, ?>) f)
                                .filter(f -> f.getAction() instanceof SinkAction)
                                .collect(Collectors.toList())
                        : Collections.emptyList();
        List<Flow> allFlows = new ArrayList<>();
        flow.getNext().removeAll(sinkFlows);
        sinkFlows.forEach(
                s -> {
                    long queueId = sinkSplitQueueId(s.getAction().getId());
                    IntermediateQueue queue =
                            new IntermediateQueue(
                                    queueId,
                                    s.getAction().getName() + "-Queue",
                                    s.getAction().getParallelism());
                    IntermediateExecutionFlow<?> intermediateFlow =
                            new IntermediateExecutionFlow<>(queue);
                    flow.getNext().add(intermediateFlow);
                    IntermediateExecutionFlow<?> intermediateFlowQuote =
                            new IntermediateExecutionFlow<>(queue);
                    intermediateFlowQuote.getNext().add(s);
                    allFlows.add(intermediateFlowQuote);
                });

        if (!flow.getNext().isEmpty()) {
            allFlows.addAll(
                    flow.getNext().stream()
                            .flatMap(f -> splitSinkFromFlow(f).stream())
                            .collect(Collectors.toList()));
        }
        return allFlows;
    }

    private List<Flow> splitAsyncBoundaryFromFlow(Flow flow) {
        // Only split when the producer is a normal PhysicalExecutionFlow. If the producer itself
        // is an IntermediateExecutionFlow (queue), the boundary is already isolated at this edge
        // and must not be wrapped again; otherwise it may keep inserting nested queues.
        boolean allowDirectAsyncSplit = flow instanceof PhysicalExecutionFlow;
        List<PhysicalExecutionFlow<?, ?>> targetFlows =
                allowDirectAsyncSplit
                        ? flow.getNext().stream()
                                .filter(f -> f instanceof PhysicalExecutionFlow)
                                .map(f -> (PhysicalExecutionFlow<?, ?>) f)
                                .filter(f -> f.getAction() instanceof TransformChainAction)
                                .filter(
                                        f -> {
                                            TransformChainAction<?> action =
                                                    (TransformChainAction<?>) f.getAction();
                                            if (!(action.getConfig()
                                                    instanceof TransformChainConfig)) {
                                                return false;
                                            }
                                            String start =
                                                    ((TransformChainConfig) action.getConfig())
                                                            .getStartTransformName();
                                            return observabilityConfig
                                                    .getAsyncBoundaries()
                                                    .contains(start);
                                        })
                                .collect(Collectors.toList())
                        : Collections.emptyList();

        List<Flow> allFlows = new ArrayList<>();
        flow.getNext().removeAll(targetFlows);
        targetFlows.forEach(
                f -> {
                    TransformChainAction<?> action = (TransformChainAction<?>) f.getAction();
                    String start =
                            ((TransformChainConfig) action.getConfig()).getStartTransformName();
                    int capacity = Math.max(0, observabilityConfig.capacityForBoundary(start));
                    long queueId = asyncBoundaryQueueId(action.getId());
                    IntermediateQueue queue =
                            new IntermediateQueue(
                                    queueId,
                                    action.getName() + "-AsyncBoundary-Queue",
                                    action.getParallelism(),
                                    capacity);
                    IntermediateExecutionFlow<?> intermediateFlow =
                            new IntermediateExecutionFlow<>(queue);
                    flow.getNext().add(intermediateFlow);
                    IntermediateExecutionFlow<?> intermediateFlowQuote =
                            new IntermediateExecutionFlow<>(queue);
                    intermediateFlowQuote.getNext().add(f);
                    allFlows.add(intermediateFlowQuote);
                });

        if (!flow.getNext().isEmpty()) {
            allFlows.addAll(
                    flow.getNext().stream()
                            .flatMap(f -> splitAsyncBoundaryFromFlow(f).stream())
                            .collect(Collectors.toList()));
        }
        return allFlows;
    }

    /**
     * IntermediateQueue IDs must be stable and must not collide with Action IDs or other queue IDs.
     *
     * <p>We encode different queue types into the ID space to avoid collisions even if Action IDs
     * are not globally unique across different action types.
     */
    private static long asyncBoundaryQueueId(long actionId) {
        // negative even number
        return -((actionId * 2));
    }

    private static long sinkSplitQueueId(long actionId) {
        // negative odd number
        return -((actionId * 2) + 1);
    }

    private List<Flow> getNextWrapper(List<ExecutionEdge> edges, Action start) {
        List<Action> actions =
                edges.stream()
                        .filter(e -> e.getLeftVertex().getAction().equals(start))
                        .map(e -> e.getRightVertex().getAction())
                        .collect(Collectors.toList());
        List<Flow> wrappers =
                actions.stream()
                        .filter(a -> a instanceof SinkAction)
                        .map(PhysicalExecutionFlow::new)
                        .collect(Collectors.toList());
        wrappers.addAll(
                actions.stream()
                        .filter(a -> !(a instanceof SinkAction))
                        .map(a -> new PhysicalExecutionFlow<>(a, getNextWrapper(edges, a)))
                        .collect(Collectors.toList()));
        return wrappers;
    }
}
