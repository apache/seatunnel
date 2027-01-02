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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.diagnostic.WorkerGroupSnapshot;
import org.apache.seatunnel.engine.server.operation.UpdateWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupChange;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupConflictException;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupDefinition;
import org.apache.seatunnel.engine.server.resourcemanager.group.WorkerGroupNotFoundException;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.GetWorkerGroupsOperation;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Reads the worker groups and changes them one group or one worker at a time. Both happen on the
 * active master, because only it knows the registered workers and only it writes the definition;
 * any other node forwards the call.
 */
public class WorkerGroupService extends BaseService {

    /** Path segment between the name of a group and the name of one of its workers. */
    private static final String WORKERS_SEGMENT = "workers";

    /** Query parameter that makes a change depend on the version the caller read. */
    private static final String VERSION_PARAMETER = WorkerGroupDefinition.FIELD_VERSION;

    public WorkerGroupService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    /** Returns the local master's snapshot or the one read from the current master. */
    public WorkerGroupSnapshot getWorkerGroups() {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        if (seaTunnelServer == null) {
            return (WorkerGroupSnapshot)
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine, new GetWorkerGroupsOperation())
                            .join();
        }
        return GetWorkerGroupsOperation.getWorkerGroupSnapshot(seaTunnelServer);
    }

    /**
     * Handles a POST request below {@code /worker-groups}.
     *
     * <ul>
     *   <li>{@code /{group}} creates the group, or replaces all its members, with the JSON array of
     *       worker names in the body, for example {@code ["worker-a", "worker-b"]}
     *   <li>{@code /{group}/workers/{worker}} adds one worker to the group; for the built-in
     *       default group it puts back a worker that was removed from it
     * </ul>
     *
     * @param path the request path after {@code /worker-groups}
     * @param queryParameters query parameters of the request; only {@code version} is accepted
     * @param requestBody the request body; only read when the path names a group
     * @return the worker groups after the change
     * @throws IllegalArgumentException if the path, a query parameter, the body or a name is
     *     malformed
     * @throws WorkerGroupNotFoundException if a worker is added to a group that is not defined
     * @throws WorkerGroupConflictException if the request is based on an outdated version
     */
    public WorkerGroupSnapshot addOrReplace(
            String path, Map<String, String> queryParameters, byte[] requestBody) {
        String[] target = parseTarget(path);
        WorkerGroupChange change =
                target.length == 1
                        ? WorkerGroupChange.setGroup(target[0], readWorkerNames(requestBody))
                        : WorkerGroupChange.addWorker(target[0], target[1]);
        return updateWorkerGroups(change.basedOn(readVersion(queryParameters)));
    }

    /**
     * Handles a DELETE request below {@code /worker-groups}.
     *
     * <ul>
     *   <li>{@code /{group}} deletes the group
     *   <li>{@code /{group}/workers/{worker}} removes one worker from the group; for the built-in
     *       default group this keeps the worker for the jobs of the groups it is a member of
     * </ul>
     *
     * @param path the request path after {@code /worker-groups}
     * @param queryParameters query parameters of the request; only {@code version} is accepted
     * @return the worker groups after the change
     * @throws IllegalArgumentException if the path, a query parameter or a name is malformed
     * @throws WorkerGroupNotFoundException if the group is not defined, or the worker is not a
     *     member of it
     * @throws WorkerGroupConflictException if the request is based on an outdated version, or
     *     deletes a group that jobs still use
     */
    public WorkerGroupSnapshot remove(String path, Map<String, String> queryParameters) {
        String[] target = parseTarget(path);
        WorkerGroupChange change =
                target.length == 1
                        ? WorkerGroupChange.deleteGroup(target[0])
                        : WorkerGroupChange.removeWorker(target[0], target[1]);
        return updateWorkerGroups(change.basedOn(readVersion(queryParameters)));
    }

    /**
     * Handles {@code POST /recover-worker-groups}: after the stored worker groups could not be
     * read, it puts the newest stored version that can be read back in place. Jobs are not placed
     * with it yet, so that the groups can be checked and changed first.
     *
     * @param path the request path after {@code /recover-worker-groups}; must be empty
     * @param queryParameters query parameters of the request; only {@code version} is accepted
     * @return the recovered worker groups
     * @throws IllegalArgumentException if the path or a query parameter is malformed
     * @throws WorkerGroupConflictException if the worker groups can be read or are already being
     *     recovered, or the request is based on an outdated version
     */
    public WorkerGroupSnapshot recover(String path, Map<String, String> queryParameters) {
        rejectPath(RestConstant.REST_URL_RECOVER_WORKER_GROUPS, path);
        return updateWorkerGroups(
                WorkerGroupChange.recover().basedOn(readVersion(queryParameters)));
    }

    /**
     * Handles {@code POST /resume-worker-groups}: it lets jobs be placed again with the worker
     * groups that were recovered.
     *
     * @param path the request path after {@code /resume-worker-groups}; must be empty
     * @param queryParameters query parameters of the request; only {@code version} is accepted
     * @return the worker groups that jobs are placed with from now on
     * @throws IllegalArgumentException if the path or a query parameter is malformed
     * @throws WorkerGroupConflictException if the worker groups are not being recovered, or the
     *     request is based on an outdated version
     */
    public WorkerGroupSnapshot resume(String path, Map<String, String> queryParameters) {
        rejectPath(RestConstant.REST_URL_RESUME_WORKER_GROUPS, path);
        return updateWorkerGroups(WorkerGroupChange.resume().basedOn(readVersion(queryParameters)));
    }

    /**
     * Rejects a request that names something behind a path that takes nothing. It would otherwise
     * look as if only the named group had been recovered or resumed.
     */
    private static void rejectPath(String url, String path) {
        if (path != null && !path.isEmpty() && !"/".equals(path)) {
            throw new IllegalArgumentException(
                    String.format(
                            "POST %s applies to all worker groups and takes no path, but got "
                                    + "'%s%s'.",
                            url, url, path));
        }
    }

    /**
     * Applies one change on the active master.
     *
     * @param change the change to apply
     * @return the worker groups after the change
     */
    public WorkerGroupSnapshot updateWorkerGroups(WorkerGroupChange change) {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(true);
        try {
            if (seaTunnelServer == null) {
                return (WorkerGroupSnapshot)
                        NodeEngineUtil.sendOperationToMasterNode(
                                        nodeEngine, new UpdateWorkerGroupsOperation(change))
                                .join();
            }
            return seaTunnelServer.getCoordinatorService().updateWorkerGroups(change).join();
        } catch (RuntimeException e) {
            throw unwrapRejection(e);
        }
    }

    /**
     * Reads the group, and the worker if there is one, that a request path names.
     *
     * <p>Every other path is rejected instead of being matched loosely. A request that lost its
     * worker name, for example because a shell variable was empty, must not turn into a request
     * that deletes the whole group.
     *
     * @param path the request path after {@code /worker-groups}, for example {@code /A} or {@code
     *     /A/workers/worker-c}
     * @return the group name, followed by the worker name when the path names a worker
     */
    private static String[] parseTarget(String path) {
        // A path starts with '/', so the first element is always empty.
        String[] segments = path == null ? new String[0] : path.split("/", -1);
        boolean namesGroup = segments.length == 2 && !segments[1].isEmpty();
        boolean namesWorker =
                segments.length == 4
                        && !segments[1].isEmpty()
                        && WORKERS_SEGMENT.equals(segments[2])
                        && !segments[3].isEmpty();
        if (namesGroup) {
            return new String[] {segments[1]};
        }
        if (namesWorker) {
            return new String[] {segments[1], segments[3]};
        }
        throw new IllegalArgumentException(
                String.format(
                        "'%s%s' names neither a worker group nor a worker of a group. Use %s/{group} "
                                + "for a group and %s/{group}/%s/{worker} for one of its workers.",
                        RestConstant.REST_URL_WORKER_GROUPS,
                        path == null ? "" : path,
                        RestConstant.REST_URL_WORKER_GROUPS,
                        RestConstant.REST_URL_WORKER_GROUPS,
                        WORKERS_SEGMENT));
    }

    /**
     * Reads the optional version a change is based on.
     *
     * <p>Another parameter is rejected: a misspelled {@code version} would otherwise be ignored and
     * the change applied without the check the caller asked for.
     *
     * @return the version, or null when the request does not depend on one
     */
    private static Long readVersion(Map<String, String> queryParameters) {
        for (String name : queryParameters.keySet()) {
            if (!VERSION_PARAMETER.equals(name)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Unknown query parameter '%s'. The only supported parameter is "
                                        + "'%s'.",
                                name, VERSION_PARAMETER));
            }
        }
        String version = queryParameters.get(VERSION_PARAMETER);
        if (version == null) {
            return null;
        }
        try {
            long parsed = Long.parseLong(version.trim());
            if (parsed >= 0) {
                return parsed;
            }
        } catch (NumberFormatException e) {
            // reported below, together with a negative number
        }
        throw new IllegalArgumentException(
                String.format(
                        "'%s' must be the version returned by GET %s, but was '%s'. Leave the "
                                + "parameter out to change the groups whatever their version is.",
                        VERSION_PARAMETER, RestConstant.REST_URL_WORKER_GROUPS, version));
    }

    /**
     * Reads the members of a group from the request body.
     *
     * <p>The list is required. An empty body must not be read as an empty list, because a request
     * that lost its body would then remove every member of the group.
     */
    private List<String> readWorkerNames(byte[] requestBody) {
        JsonNode body =
                requestBody == null || requestBody.length == 0 ? null : requestHandle(requestBody);
        if (body == null || !body.isArray()) {
            throw new IllegalArgumentException(
                    "The request body must be a JSON array with the worker names of the group, "
                            + "for example [\"worker-a\", \"worker-b\"]. Send [] for a group "
                            + "without members.");
        }
        List<String> workerNames = new ArrayList<>();
        for (JsonNode item : body) {
            if (!item.isTextual()) {
                throw new IllegalArgumentException(
                        "The request body must only contain worker names as strings.");
            }
            workerNames.add(item.asText());
        }
        return workerNames;
    }

    /**
     * Finds the rejection behind a failed change. The change runs on another thread, and possibly
     * on another node, so the exception that says why it was rejected arrives wrapped.
     */
    private static RuntimeException unwrapRejection(RuntimeException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof WorkerGroupConflictException
                    || cause instanceof WorkerGroupNotFoundException
                    || cause instanceof IllegalArgumentException) {
                return (RuntimeException) cause;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return failure;
    }
}
