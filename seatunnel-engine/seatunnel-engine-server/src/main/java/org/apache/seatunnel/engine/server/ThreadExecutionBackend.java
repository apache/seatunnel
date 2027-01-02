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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.core.classloader.ClassLoaderHandle;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.execution.ExecutionBackend;
import org.apache.seatunnel.engine.server.execution.ExecutionRef;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupUtils;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.apache.commons.collections4.CollectionUtils;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.jet.impl.execution.init.CustomClassLoadedObject;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

import static java.util.Collections.emptyList;

/**
 * Runs commands in the worker JVM. The service admits the command before handing it to this
 * backend. Deserialization borrows a loader handle. Only the deployment may return the underlying
 * references, including those acquired before a task ID was available.
 */
final class ThreadExecutionBackend implements ExecutionBackend {
    private final TaskExecutionService runtime;

    ThreadExecutionBackend(TaskExecutionService runtime) {
        this.runtime = runtime;
    }

    @Override
    public TaskDeployState deploy(TaskGroupImmutableInformation info, ExecutionRef target) {
        target.validateAgainst(info);
        SlotContext slot = runtime.preparingSlot(target);
        WorkerJobTable.Deployment deployment;
        if (slot == null) {
            deployment = runtime.getJobTable().beginDeployment(info.getJobId());
        } else {
            deployment = slot.beginDeployment(info.getJobId());
        }
        TaskGroupContext context;
        try {
            ConcurrentHashMap<Long, ClassLoader> loaders = new ConcurrentHashMap<>();
            ConcurrentHashMap<Long, Collection<URL>> jars = new ConcurrentHashMap<>();
            TaskGroup group =
                    deserializeTasks(info, deployment.getClassLoaderHandle(), loaders, jars);
            context = new TaskGroupContext(target, group, loaders, jars, deployment);
        } catch (Throwable failure) {
            // Preserve the original diagnostic even if a custom loader service fails on release.
            try {
                deployment.close();
            } catch (Throwable cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
            return TaskDeployState.failed(failure);
        }
        runtime.deployLocalTask(context, slot);
        return TaskDeployState.success();
    }

    private TaskGroup deserializeTasks(
            TaskGroupImmutableInformation info,
            ClassLoaderHandle handle,
            ConcurrentHashMap<Long, ClassLoader> loaders,
            ConcurrentHashMap<Long, Collection<URL>> taskJars)
            throws Exception {
        NodeEngineImpl nodeEngine = runtime.getNodeEngine();
        List<Data> data = info.getTasksData();
        List<Task> tasks = new ArrayList<>(data.size());
        for (int i = 0; i < data.size(); i++) {
            List<URL> classpath = resolveClasspath(info, i);
            ClassLoader loader = handle.getOrResolveClassLoader(classpath);
            Task task;
            if (classpath.isEmpty()) {
                task = nodeEngine.getSerializationService().toObject(data.get(i));
            } else {
                task =
                        CustomClassLoadedObject.deserializeWithCustomClassLoader(
                                nodeEngine.getSerializationService(), loader, data.get(i));
            }
            tasks.add(task);
            loaders.put(task.getTaskID(), loader);
            taskJars.put(task.getTaskID(), classpath);
        }
        return TaskGroupUtils.createTaskGroup(
                info.getTaskGroupType(),
                info.getTaskGroupLocation(),
                info.getTaskGroupName(),
                tasks);
    }

    private List<URL> resolveClasspath(TaskGroupImmutableInformation info, int index) {
        Set<ConnectorJarIdentifier> identifiers = info.getConnectorJarIdentifiers().get(index);
        Collection<URL> jars;
        if (CollectionUtils.isNotEmpty(identifiers)) {
            jars = runtime.getServerConnectorPackageClient().getConnectorJarFromLocal(identifiers);
        } else {
            jars = info.getJars().get(index);
        }
        if (jars == null) {
            return emptyList();
        }
        return new ArrayList<>(jars);
    }

    @Override
    public void cancel(ExecutionRef target) {
        runtime.cancelLocal(target);
    }

    @Override
    public CompletionStage<Void> cleanAsync(ExecutionRef target) {
        try {
            runtime.cleanLocal(target.location(), target.executionId());
            return CompletableFuture.completedFuture(null);
        } catch (IllegalStateException active) {
            return CompletableFuture.failedFuture(active);
        }
    }

    @Override
    public void close() {
        runtime.shutdownLocal();
    }
}
