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
package org.apache.seatunnel.connectors.seatunnel.aircall;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Stores a root collection and its current child position without retaining record bodies. Copied
 * digests and cursors preserve the exact accepted boundary, including frozen windows and terminal
 * recovery.
 */
final class AircallSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private static final int MAX_WINDOWS = 100000;
    final int version = 1;
    final byte[] identity;
    final long end;
    int group = -1;
    long from;
    long until;
    int windows;
    Cursor root = new Cursor();
    boolean parentCommitted;
    int childIndex;
    Cursor child = new Cursor();

    AircallSplit(byte[] identity, long end) {
        this.identity = identity.clone();
        this.end = end;
    }

    /**
     * Detaches every mutable cursor, digest and history collection from later reader progress. The
     * fixed identity and cutoff remain the same scan boundary; no row data or transport resource is
     * retained.
     */
    AircallSplit copy() {
        AircallSplit copy = new AircallSplit(identity, end);
        copy.group = group;
        copy.from = from;
        copy.until = until;
        copy.windows = windows;
        copy.root = root.copy();
        copy.parentCommitted = parentCommitted;
        copy.childIndex = childIndex;
        copy.child = child.copy();
        return copy;
    }

    /**
     * Resets parent and child positions together before opening the next selected root. The
     * terminal group has an empty position so recovery can finish without issuing another provider
     * request.
     */
    void nextGroup(AircallConfig config) {
        group++;
        from = 0;
        until = 0;
        windows = 0;
        root = new Cursor();
        resetParent();
        if (group < config.groups.size() && config.groups.get(group).root.windowed()) {
            AircallResource resource = config.groups.get(group).root;
            openWindow(config, resource, config.first(resource, end));
        }
    }

    /**
     * Narrows only an uncommitted root query when the native result ceiling is detected. Previously
     * accepted rows or parent ownership prohibit restarting a smaller window, avoiding silent
     * source loss.
     */
    void narrow(AircallConfig config, AircallResource resource) {
        if (root.page != 1 || root.index != 0 || parentCommitted || !resource.splittable()) {
            throw resource.failure(
                    "10,000-result boundary cannot be recovered without dropping rows");
        }
        if (from == 0) {
            openWindow(config, resource, AircallConfig.EARLIEST);
        } else {
            long length = until - from;
            if (length <= 1) {
                throw resource.failure(
                        "10,000-result boundary in one second; cannot subdivide further");
            }
            until = from + length / 2;
            chargeWindow(resource);
        }
    }

    /**
     * Commits the completed root page into its native continuation, next time window or next group.
     * The reader invokes this after publication under its collector and progress monitors.
     */
    void nextRootPage(AircallConfig config, AircallResource resource, AircallPage page) {
        resetParent();
        if (page.more) {
            root.advance(page);
        } else if (until != 0 && until < end) {
            openWindow(config, resource, until);
            root = new Cursor();
        } else {
            nextGroup(config);
        }
    }

    /**
     * Clears the child traversal when a parent or root boundary is advanced. The reader changes
     * this together with root progress, so a checkpoint cannot bind a new parent to an old child
     * cursor.
     */
    void resetParent() {
        parentCommitted = false;
        childIndex = 0;
        child = new Cursor();
    }

    /**
     * Rejects inconsistent restored windows, terminal markers and child ownership before
     * assignment. Existing native page limits remain the admission contract rather than a new
     * arbitrary restore restriction.
     */
    void validate(AircallConfig config) {
        boolean terminal = group == config.groups.size();
        int children = terminal ? 0 : config.groups.get(group).children.size();
        if (windows < 0
                || windows > MAX_WINDOWS
                || ((from == 0) != (until == 0))
                || (from != 0
                        && (from < AircallConfig.EARLIEST
                                || until <= from
                                || until > end
                                || terminal
                                || !config.groups.get(group).root.splittable()))
                || childIndex < 0
                || childIndex > children
                || (parentCommitted && children == 0)
                || (!parentCommitted && (childIndex != 0 || child.page != 1 || child.index != 0))
                || (terminal && (root.page != 1 || root.index != 0))) {
            throw new IllegalStateException(
                    "Aircall checkpoint has an invalid acquisition boundary");
        }
        root.validate(config, parentCommitted);
        child.validate(config, false);
    }

    @Override
    public String splitId() {
        return "aircall-account-scan";
    }

    private void openWindow(AircallConfig config, AircallResource resource, long lower) {
        from = lower;
        until = Math.min(end, lower + config.window(resource));
        chargeWindow(resource);
    }

    private void chargeWindow(AircallResource resource) {
        if (++windows > MAX_WINDOWS) {
            throw resource.failure("window limit exceeded");
        }
    }

    /**
     * Stores a bounded native page position and its complete-page digest while a prefix is
     * accepted. Copies own their arrays/history, and advancing a page clears the old prefix rather
     * than replaying it.
     */
    static final class Cursor implements Serializable {
        private static final long serialVersionUID = 1L;
        private static final int HISTORY_LIMIT = 256;
        int page = 1;
        String token;
        int index;
        byte[] digest = new byte[0];
        final Deque<String> recentlySeen = new ArrayDeque<>();

        /**
         * Copies digest bytes and bounded history into a detached native page position. Future row
         * acceptance and continuation changes cannot mutate the checkpoint snapshot held by the
         * engine.
         */
        Cursor copy() {
            Cursor copy = new Cursor();
            copy.page = page;
            copy.token = token;
            copy.index = index;
            copy.digest = digest.clone();
            copy.recentlySeen.addAll(recentlySeen);
            return copy;
        }

        /**
         * Advances to the returned native continuation after the complete page is accepted. It
         * resets the prefix digest and remembers bounded page/token fingerprints so a later
         * repeated continuation fails explicitly.
         */
        void advance(AircallPage pageResult) {
            page++;
            token = pageResult.continuation;
            index = 0;
            digest = new byte[0];
            remember(pageResult.fingerprint);
            if (token != null) {
                remember(AircallPage.cursorFingerprint(token));
            }
        }

        private void remember(String value) {
            if (value != null) {
                if (recentlySeen.size() == HISTORY_LIMIT) {
                    recentlySeen.removeFirst();
                }
                recentlySeen.addLast(value);
            }
        }

        /**
         * Admits only a bounded existing native page/token/prefix position. A saved committed
         * parent also requires its full root-page digest even when that parent occupies index zero.
         */
        private void validate(AircallConfig config, boolean committedParent) {
            if (page < 1
                    || page > config.maxPages
                    || (token != null && token.length() > AircallResource.MAX_CURSOR)
                    || index < 0
                    || index >= AircallResource.QUERY_CAP
                    || recentlySeen.size() > HISTORY_LIMIT
                    || (index != 0 || committedParent ? digest.length != 32 : digest.length != 0)) {
                throw new IllegalStateException("Aircall checkpoint has an invalid page position");
            }
        }
    }
}
