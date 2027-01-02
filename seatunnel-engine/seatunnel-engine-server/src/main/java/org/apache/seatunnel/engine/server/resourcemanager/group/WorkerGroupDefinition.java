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

package org.apache.seatunnel.engine.server.resourcemanager.group;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.common.config.server.WorkerGroupConfig;

import lombok.Getter;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * One version of the worker group definition: the defined groups with the names of their member
 * workers, and the names of the workers that are kept out of the built-in default group.
 *
 * <p>Instances are immutable. Every accepted change creates a new instance with the next version,
 * and so does a master that takes the definition over, so a reader that holds an instance sees one
 * consistent definition.
 *
 * <p>The definition is stored as a JSON document. Unknown fields are ignored when it is read, so a
 * node can read a document that was written by a newer node during a rolling upgrade. The known
 * fields have to be there with the types they are written in, see {@link #fromJson(String)}.
 *
 * <p>A definition can be marked as {@link #isRecovering() recovering}. It then describes the groups
 * an administrator is still checking after a stored document could not be read, and no job is
 * placed with it. The mark is part of the document, so a master that takes over keeps it.
 */
@Getter
public final class WorkerGroupDefinition {

    /** The definition of a cluster on which nothing has been defined yet. */
    public static final WorkerGroupDefinition EMPTY =
            new WorkerGroupDefinition(0L, Collections.emptyMap(), Collections.emptySet(), false);

    /**
     * Longest accepted worker reference. A reference is either a configured worker name or an
     * address in the form {@code host:port}, so it can be longer than a group name.
     */
    public static final int WORKER_REFERENCE_MAX_LENGTH = 255;

    public static final String FIELD_VERSION = "version";
    public static final String FIELD_GROUPS = "groups";
    public static final String FIELD_EXCLUDED_FROM_DEFAULT = "excludedFromDefault";
    public static final String FIELD_RECOVERING = "recovering";

    /**
     * Goes up by one with every accepted change and each time a master takes the definition over.
     * It is 0 only as long as no master has stored a definition.
     */
    private final long version;

    /** Group name to the names of its member workers, in the order they were defined. */
    private final Map<String, Set<String>> groups;

    /** Names of the workers that are not members of the built-in default group. */
    private final Set<String> excludedFromDefault;

    /**
     * Whether the definition is still being recovered. It can be changed like any other, but no job
     * is placed with it until placement is resumed.
     */
    private final boolean recovering;

    private WorkerGroupDefinition(
            long version,
            Map<String, Set<String>> groups,
            Set<String> excludedFromDefault,
            boolean recovering) {
        this.version = version;
        this.groups = groups;
        this.excludedFromDefault = excludedFromDefault;
        this.recovering = recovering;
    }

    /**
     * Creates a validated definition.
     *
     * @param version version number of the definition, not negative
     * @param groups group name to member worker names; null means no group
     * @param excludedFromDefault names of the workers kept out of the built-in default group; null
     *     means none
     * @return an immutable copy that is not marked as recovering; surrounding whitespace of worker
     *     names is removed and a worker listed twice in one group is kept once
     * @throws IllegalArgumentException if a group name is malformed or reserved, or a worker name
     *     is empty, too long or contains whitespace or '/'
     */
    public static WorkerGroupDefinition of(
            long version,
            Map<String, ? extends Collection<String>> groups,
            Collection<String> excludedFromDefault) {
        if (version < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' must not be negative, but was %d.", FIELD_VERSION, version));
        }
        Map<String, Set<String>> copiedGroups = new LinkedHashMap<>();
        if (groups != null) {
            for (Map.Entry<String, ? extends Collection<String>> group : groups.entrySet()) {
                String groupName = group.getKey();
                if (WorkerGroupConfig.DEFAULT_GROUP.equals(groupName)) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "'%s' is the built-in worker group and cannot be defined.",
                                    WorkerGroupConfig.DEFAULT_GROUP));
                }
                if (!WorkerGroupConfig.isValidName(groupName)) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Invalid worker group name '%s': a name may only contain "
                                            + "letters, digits, '-', '_' and '.', and must be 1 to "
                                            + "%d characters long.",
                                    groupName, WorkerGroupConfig.NAME_MAX_LENGTH));
                }
                copiedGroups.put(
                        groupName,
                        Collections.unmodifiableSet(
                                copyWorkerReferences(
                                        group.getValue(), "worker group '" + groupName + "'")));
            }
        }
        return new WorkerGroupDefinition(
                version,
                Collections.unmodifiableMap(copiedGroups),
                Collections.unmodifiableSet(
                        copyWorkerReferences(
                                excludedFromDefault, "'" + FIELD_EXCLUDED_FROM_DEFAULT + "'")),
                false);
    }

    private static Set<String> copyWorkerReferences(Collection<String> workers, String where) {
        Set<String> references = new LinkedHashSet<>();
        if (workers == null) {
            return references;
        }
        for (String worker : workers) {
            references.add(normalizeWorkerName(worker, where));
        }
        return references;
    }

    /**
     * Validates one worker name and removes its surrounding whitespace.
     *
     * <p>A name is the configured {@code worker-name} of a worker or its address as {@code
     * host:port}. Neither contains whitespace or a slash, so such a name is rejected: it could
     * never match a worker, and a single worker is addressed by its name in the request path.
     *
     * @param worker name as sent by the caller, may be null
     * @param where what the name belongs to, used in the error message
     * @return the name without surrounding whitespace
     * @throws IllegalArgumentException if the name is empty, too long or contains whitespace or '/'
     */
    public static String normalizeWorkerName(String worker, String where) {
        String reference = worker == null ? "" : worker.trim();
        if (reference.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format("The member list of %s contains an empty worker name.", where));
        }
        if (reference.length() > WORKER_REFERENCE_MAX_LENGTH) {
            throw new IllegalArgumentException(
                    String.format(
                            "A worker name in %s is longer than %d characters.",
                            where, WORKER_REFERENCE_MAX_LENGTH));
        }
        for (int i = 0; i < reference.length(); i++) {
            char character = reference.charAt(i);
            if (character == '/' || Character.isWhitespace(character)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Invalid worker name '%s' in %s: a worker name must not contain "
                                        + "whitespace or '/'.",
                                reference, where));
            }
        }
        return reference;
    }

    /** Returns the same groups, exclusions and recovering mark under another version number. */
    public WorkerGroupDefinition withVersion(long newVersion) {
        return new WorkerGroupDefinition(newVersion, groups, excludedFromDefault, recovering);
    }

    /** Returns the same version, groups and exclusions, marked as recovering or not. */
    public WorkerGroupDefinition withRecovering(boolean newRecovering) {
        return new WorkerGroupDefinition(version, groups, excludedFromDefault, newRecovering);
    }

    /**
     * Tells whether another definition describes the same membership, whatever its version and
     * whether it is being recovered.
     *
     * @param other definition to compare with
     * @return true when both define the same groups with the same members and exclude the same
     *     workers from the built-in default group; the order of groups and members is ignored
     */
    public boolean hasSameMembership(WorkerGroupDefinition other) {
        return groups.equals(other.groups) && excludedFromDefault.equals(other.excludedFromDefault);
    }

    /** Serializes the definition to the JSON document that is kept in the cluster state. */
    public String toJson() {
        ObjectNode root = JsonUtils.createObjectNode();
        root.put(FIELD_VERSION, version);
        ObjectNode groupsNode = root.putObject(FIELD_GROUPS);
        groups.forEach(
                (groupName, members) -> {
                    ArrayNode membersNode = groupsNode.putArray(groupName);
                    members.forEach(membersNode::add);
                });
        ArrayNode excludedNode = root.putArray(FIELD_EXCLUDED_FROM_DEFAULT);
        excludedFromDefault.forEach(excludedNode::add);
        if (recovering) {
            // Only written while it applies, so that the document of a definition in use is the
            // same as before the mark existed.
            root.put(FIELD_RECOVERING, true);
        }
        return root.toString();
    }

    /**
     * Reads a definition from its JSON document.
     *
     * <p>The fields that {@link #toJson()} writes must be there with the types it writes them in. A
     * field that is missing or has another type is not read as "no group", "no worker" or "not
     * recovering": such a document would be taken for a definition that keeps fewer workers apart
     * than the one that was stored. Fields that this node does not know are ignored.
     *
     * @param json document written by {@link #toJson()}
     * @return the validated definition
     * @throws IllegalArgumentException if the document is not valid JSON, lacks a field or has a
     *     field of another type than {@link #toJson()} writes, or does not describe a valid
     *     definition
     */
    public static WorkerGroupDefinition fromJson(String json) {
        JsonNode root;
        try {
            root = JsonUtils.stringToJsonNode(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(
                    "The worker group definition is not valid JSON: " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException(
                    "The worker group definition must be a JSON object.");
        }
        JsonNode versionNode = root.get(FIELD_VERSION);
        if (versionNode == null
                || !versionNode.isIntegralNumber()
                || !versionNode.canConvertToLong()) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' must be a whole number, but it is %s.",
                            FIELD_VERSION, describe(versionNode)));
        }
        JsonNode groupsNode = root.get(FIELD_GROUPS);
        if (groupsNode == null || !groupsNode.isObject()) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' must be an object that maps each group name to its member "
                                    + "list, but it is %s.",
                            FIELD_GROUPS, describe(groupsNode)));
        }
        Map<String, List<String>> groups = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = groupsNode.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> group = fields.next();
            groups.put(
                    group.getKey(),
                    readWorkerReferences(
                            group.getValue(), "worker group '" + group.getKey() + "'"));
        }
        List<String> excludedFromDefault =
                readWorkerReferences(
                        root.get(FIELD_EXCLUDED_FROM_DEFAULT),
                        "'" + FIELD_EXCLUDED_FROM_DEFAULT + "'");
        JsonNode recoveringNode = root.get(FIELD_RECOVERING);
        if (recoveringNode != null && !recoveringNode.isBoolean()) {
            throw new IllegalArgumentException(
                    String.format(
                            "'%s' must be true or false, but it is %s.",
                            FIELD_RECOVERING, describe(recoveringNode)));
        }
        return of(versionNode.longValue(), groups, excludedFromDefault)
                .withRecovering(recoveringNode != null && recoveringNode.booleanValue());
    }

    /**
     * Returns a stored document under another version number. Everything else stays as it is
     * stored, the fields that this node does not know included, so that a node of an older version
     * can store a document of a newer node again without losing what the newer node wrote.
     *
     * @param json document that {@link #fromJson(String)} can read
     * @param newVersion the version number of the returned document
     * @return the document with the new version number
     * @throws IllegalArgumentException if the document is not a JSON object
     */
    public static String documentWithVersion(String json, long newVersion) {
        JsonNode root;
        try {
            root = JsonUtils.stringToJsonNode(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(
                    "The worker group definition is not valid JSON: " + e.getOriginalMessage(), e);
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException(
                    "The worker group definition must be a JSON object.");
        }
        ((ObjectNode) root).put(FIELD_VERSION, newVersion);
        return root.toString();
    }

    /**
     * Reads one stored member list.
     *
     * @param arrayNode the stored value, null when the field is missing
     * @param where what the list belongs to, used in the error message
     * @return the worker names as they are stored
     * @throws IllegalArgumentException if the value is not an array of strings
     */
    private static List<String> readWorkerReferences(JsonNode arrayNode, String where) {
        if (arrayNode == null || !arrayNode.isArray()) {
            throw new IllegalArgumentException(
                    String.format(
                            "The member list of %s must be an array of worker names, but it is "
                                    + "%s.",
                            where, describe(arrayNode)));
        }
        List<String> references = new ArrayList<>();
        for (JsonNode item : arrayNode) {
            if (!item.isTextual()) {
                throw new IllegalArgumentException(
                        String.format(
                                "The member list of %s must only contain worker names as "
                                        + "strings, but it contains %s.",
                                where, describe(item)));
            }
            references.add(item.textValue());
        }
        return references;
    }

    /** Says what a stored value is, for the message that tells why a document cannot be read. */
    private static String describe(JsonNode node) {
        if (node == null) {
            return "missing";
        }
        switch (node.getNodeType()) {
            case OBJECT:
                return "an object";
            case ARRAY:
                return "an array";
            case STRING:
                return "a string";
            case NUMBER:
                return "the number " + node.asText();
            case BOOLEAN:
                return "a boolean";
            case NULL:
                return "null";
            default:
                return "of type " + node.getNodeType();
        }
    }

    @Override
    public String toString() {
        return toJson();
    }
}
