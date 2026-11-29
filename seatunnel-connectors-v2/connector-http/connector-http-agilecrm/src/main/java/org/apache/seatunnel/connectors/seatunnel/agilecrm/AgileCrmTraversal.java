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

package org.apache.seatunnel.connectors.seatunnel.agilecrm;

import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.agilecrm.AgileCrmClient.fail;

/**
 * Owns the unreleased v2 traversal position and exactly accepted page prefix. Checkpoints copy IDs,
 * cursor history and count/hash, never payloads or credentials. Page progress advances only when
 * its complete validated row sequence has been accepted.
 */
final class AgileCrmTraversal implements SourceSplit {
    private static final long serialVersionUID = 2L;
    private static final int MAX_PARENTS = 100000;
    private static final int MAX_CONTEXT_PAGES = 10000;
    private static final int MAX_SCAN_PAGES = 200000;

    // This identity includes the unmerged v2 format marker, while excluding rotatable credentials.
    final String stateKey;
    // Encounter-ordered parents survive discovery completion; the set deduplicates discovery only.
    private final List<Long> parents;
    private final Set<Long> discovered;
    // Bounded digest history detects cycles within the current parent/list scope.
    private final Set<String> cursors;
    boolean discovery;
    boolean finished;
    private String cursor;
    private int parentIndex;
    private int scopePages;
    private int scannedPages;
    // Prefix belongs to the current page; its cursor/phase advance only after the final acceptance.
    private int acceptedCount;
    private String acceptedHash;

    AgileCrmTraversal(AgileCrmSettings config) {
        stateKey = config.stateKey();
        parents = new ArrayList<>();
        discovered = new HashSet<>();
        cursors = new HashSet<>();
        discovery = config.resource.parent != null;
    }

    private AgileCrmTraversal(AgileCrmTraversal old) {
        stateKey = old.stateKey;
        parents = new ArrayList<>(old.parents);
        discovered = new HashSet<>(old.discovered);
        cursors = new HashSet<>(old.cursors);
        discovery = old.discovery;
        finished = old.finished;
        cursor = old.cursor;
        parentIndex = old.parentIndex;
        scopePages = old.scopePages;
        scannedPages = old.scannedPages;
        acceptedCount = old.acceptedCount;
        acceptedHash = old.acceptedHash;
    }

    @Override
    public String splitId() {
        return "agilecrm-resource-list";
    }

    /**
     * Detaches every mutable collection and copies the accepted prefix for checkpoint ownership.
     */
    AgileCrmTraversal snapshot() {
        return new AgileCrmTraversal(this);
    }

    Long parentId() {
        return parentIndex < parents.size() && !discovery ? parents.get(parentIndex) : null;
    }

    /**
     * Keeps the current page/parent cursor until its complete accepted row sequence advances.
     *
     * <p>Restored partial pages must refetch this same request before skipping a verified prefix.
     */
    AgileCrmResource.Request nextRequest(AgileCrmSettings config)
            throws AgileCrmClient.ReadFailure {
        if (scopePages == MAX_CONTEXT_PAGES || scannedPages == MAX_SCAN_PAGES) {
            throw fail(config.resource, "scan exceeded its page limit");
        }
        AgileCrmResource resource = discovery ? config.resource.parent : config.resource;
        return resource.list(config, parentId(), cursor);
    }

    /**
     * Checks prospective progress before collecting any records in this page.
     *
     * <p>The bounded cursor digest history must reject cycles before publishing duplicate page
     * output.
     */
    String checkNext(AgileCrmResource resource, String candidate)
            throws AgileCrmClient.ReadFailure {
        if (candidate == null) {
            return null;
        }
        try {
            String digest =
                    Base64.getEncoder()
                            .encodeToString(
                                    MessageDigest.getInstance("SHA-256")
                                            .digest(candidate.getBytes(StandardCharsets.UTF_8)));
            if (cursors.contains(digest)) {
                throw fail(resource, "pagination repeated a cursor");
            }
            return digest;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    /**
     * Accepts validated parent IDs before child traversal without publishing source rows.
     *
     * <p>Discovery deduplication retains encounter order and enforces the existing parent cap.
     */
    void discover(AgileCrmResource resource, Set<Long> parentIds)
            throws AgileCrmClient.ReadFailure {
        parentIds.removeAll(discovered);
        if (parentIds.size() > MAX_PARENTS - parents.size()) {
            throw fail(resource, "parent discovery exceeded 100000 IDs");
        }
        parents.addAll(parentIds);
        discovered.addAll(parentIds);
    }

    /**
     * Validates the refetched accepted prefix before output; hashes preserve every String code
     * unit. Only bounded transient digests are prepared here, outside collector/state critical
     * sections.
     */
    List<String> verifiedPrefixes(AgileCrmResource resource, List<SeaTunnelRow> rows)
            throws AgileCrmClient.ReadFailure {
        if (acceptedCount < 0
                || acceptedCount > rows.size()
                || (acceptedCount == 0 && acceptedHash != null)
                || (acceptedCount > 0 && acceptedHash == null)) {
            throw fail(resource, "checkpoint accepted prefix is missing from the refetched page");
        }
        List<String> hashes = new ArrayList<>(rows.size());
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] previous = new byte[32];
            for (SeaTunnelRow row : rows) {
                digest.update(previous);
                // Null tags and UTF-16 lengths separate the four fixed output columns without
                // replacement-encoding or concatenation collisions hiding a changed prefix.
                for (int column = 0; column < 4; column++) {
                    String value = (String) row.getField(column);
                    digest.update((byte) (value == null ? 0 : 1));
                    if (value != null) {
                        int length = value.length();
                        digest.update((byte) (length >>> 24));
                        digest.update((byte) (length >>> 16));
                        digest.update((byte) (length >>> 8));
                        digest.update((byte) length);
                        for (int index = 0; index < length; index++) {
                            char unit = value.charAt(index);
                            digest.update((byte) (unit >>> 8));
                            digest.update((byte) unit);
                        }
                    }
                }
                previous = digest.digest();
                hashes.add(Base64.getEncoder().encodeToString(previous));
            }
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
        if (acceptedCount > 0 && !acceptedHash.equals(hashes.get(acceptedCount - 1))) {
            throw fail(resource, "checkpoint accepted prefix changed in the refetched page");
        }
        return hashes;
    }

    int acceptedCount() {
        return acceptedCount;
    }

    /**
     * Records exactly one successful collector acceptance under the collector/state boundary.
     *
     * <p>Its hash was prepared off-lock; a later cancellation must not erase an accepted row.
     */
    void accepted(String hash) {
        acceptedCount++;
        acceptedHash = hash;
    }

    /**
     * Commits a complete page and resets its prefix atomically with its last accepted row.
     *
     * <p>The same transition owns page counters, cursor history, discovery and parent completion.
     */
    void advance(AgileCrmResource resource, String next, String digest) {
        acceptedCount = 0;
        acceptedHash = null;
        scannedPages++;
        cursor = next;
        if (cursor != null) {
            cursors.add(digest);
            scopePages++;
            return;
        }
        scopePages = 0;
        cursors.clear();
        if (discovery) {
            discovery = false;
            discovered.clear();
            finished = parents.isEmpty();
        } else if (resource.parent == null || ++parentIndex >= parents.size()) {
            parents.clear();
            finished = true;
        }
    }
}
