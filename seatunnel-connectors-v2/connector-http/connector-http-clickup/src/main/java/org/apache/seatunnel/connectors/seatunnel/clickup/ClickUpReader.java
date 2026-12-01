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

package org.apache.seatunnel.connectors.seatunnel.clickup;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpJson.CommentCursor;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpJson.Page;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpResource.Scope;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSource.Position;
import org.apache.seatunnel.connectors.seatunnel.clickup.ClickUpSource.Split;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Walks the selected resource graph using one current response at each active depth.
 *
 * <p>HTTPS and parsing run outside the checkpoint lock. Publication commits the corresponding raw
 * offset with each row, while restored ancestors are validated before reconstructing a path.
 */
final class ClickUpReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final int MAX_DEPTH = 6;
    private static final int MAX_LISTS_PER_SPACE = 65536;
    private final ClickUpConfig config;
    private final Context context;
    private final String table;
    private final ClickUpHttp http;
    private final Object progress = new Object();
    private final List<Frame> frames = new ArrayList<>(MAX_DEPTH);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    action -> {
                        Thread thread = new Thread(action, "seatunnel-clickup-retrieval");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private int pages;

    ClickUpReader(ClickUpConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new ClickUpHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes at most one bounded chunk or advances one traversal branch.
     *
     * <p>Terminal or unassigned exhausted readers notify the engine without starting a request.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws IOException {
        synchronized (output.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (finished || !assigned && noMoreSplits) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (!assigned) {
                    return;
                }
                try {
                    poll(output);
                } catch (Failure error) {
                    if (!closed.get()) {
                        throw new IOException(
                                "ClickUp resource "
                                        + config.resource.id
                                        + ": "
                                        + error.getMessage());
                    }
                }
            }
        }
    }

    private void poll(Collector<SeaTunnelRow> output) throws Failure {
        int last = frames.size() - 1;
        Scope scope = Scope.EMPTY;
        Frame space = null;
        for (int index = 0; index < last; index++) {
            Frame parent = frames.get(index);
            if (!load(parent, scope)) {
                return;
            }
            if (parent.exhausted()) {
                throw ClickUpJson.failure("checkpointed parent row is missing");
            }
            if (parent.resource == ClickUpResource.SPACE) {
                space = parent;
            } else if (parent.resource.isList()) {
                String key = ClickUpJson.fingerprint(List.of(parent.id()));
                if (space == null || !space.seenLists.contains(key)) {
                    throw ClickUpJson.failure("checkpointed List is outside its Space inventory");
                }
            }
            scope = scope.child(parent.resource, parent.id());
        }
        Frame current = frames.get(last);
        if (!load(current, scope)) {
            return;
        }
        if (!current.exhausted()) {
            if (current.resource.isResult(config.resource)) {
                emit(output, scope, space, current);
            } else {
                expand(current, space);
            }
        }
        if (current.exhausted()) {
            finishPage(current);
        }
    }

    private void expand(Frame frame, Frame space) throws Failure {
        List<ClickUpResource> branches = frame.resource.children(config.resource);
        if (frame.branch == branches.size() || !admit(frame, space, frame.id())) {
            frame.nextRow();
            return;
        }
        frames.add(new Frame(new Position(branches.get(frame.branch))));
    }

    /**
     * Prevents a moved List returned by both enumeration routes from being read twice.
     *
     * <p>The active Space keeps only List ID digests. Other shared entities retain their own
     * workspace, Space or List relationship identity.
     */
    private static boolean admit(Frame frame, Frame space, String id) throws Failure {
        if (!frame.resource.isList() || frame.admitted) {
            return true;
        }
        if (space == null) {
            throw ClickUpJson.failure("List traversal is missing its Space scope");
        }
        String key = ClickUpJson.fingerprint(List.of(id));
        if (space.seenLists.contains(key)) {
            return false;
        }
        if (space.seenLists.size() == MAX_LISTS_PER_SPACE) {
            throw ClickUpJson.failure("Space List identity budget exhausted");
        }
        space.seenLists.add(key);
        frame.admitted = true;
        return true;
    }

    private void emit(Collector<SeaTunnelRow> output, Scope scope, Frame space, Frame frame)
            throws Failure {
        int end = Math.min(frame.loaded.ids.size(), frame.offset + ROWS_PER_POLL);
        while (frame.offset < end && !closed.get()) {
            String id = frame.id();
            if (admit(frame, space, id)) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {
                                    id,
                                    scope.workspace,
                                    scope.space,
                                    scope.folder,
                                    scope.list,
                                    scope.task,
                                    frame.loaded.data.get(frame.offset)
                                });
                row.setTableId(table);
                output.collect(row);
            }
            frame.nextRow();
        }
    }

    private void finishPage(Frame frame) {
        if (frame.loaded.next) {
            frame.advance();
            return;
        }
        frames.remove(frames.size() - 1);
        if (frames.isEmpty()) {
            finished = true;
            pages = 0;
        } else {
            frames.get(frames.size() - 1).branch++;
        }
    }

    /**
     * Starts one immutable request or adopts its finished response.
     *
     * <p>A replayed response must match its saved page before the reader can skip offsets or use
     * its parent record to construct a child request.
     */
    private boolean load(Frame frame, Scope scope) throws Failure {
        if (frame.loaded != null) {
            return true;
        }
        if (pending == null) {
            if (frame.digest == null && pages >= config.maxPages) {
                throw ClickUpJson.failure("max_pages exhausted before reaching end of input");
            }
            ClickUpResource resource = frame.resource;
            CommentCursor cursor = frame.cursor;
            String target = resource.target(scope, frame.page, cursor, config);
            boolean selected = resource.isResult(config.resource);
            try {
                pending =
                        worker.submit(
                                () ->
                                        ClickUpJson.page(
                                                http.fetch(target), resource, cursor, selected));
            } catch (RejectedExecutionException ignored) {
                throw ClickUpJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page page = result(pending);
        pending = null;
        if (frame.offset > page.ids.size()
                || frame.digest != null && !frame.digest.equals(page.digest)) {
            throw ClickUpJson.failure("checkpointed page contents changed before replay");
        }
        if (!page.ids.isEmpty() && page.content.equals(frame.previous)) {
            throw ClickUpJson.failure("provider repeated the preceding page");
        }
        if (page.comment != null && frame.cursors.contains(page.comment.key())) {
            throw ClickUpJson.failure("provider repeated a List comment continuation");
        }
        if (frame.digest == null) {
            frame.digest = page.digest;
            pages++;
        }
        frame.loaded = page;
        return true;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw ClickUpJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw ClickUpJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw ClickUpJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures every active branch and accepted-page position under the publication lock.
     *
     * <p>Requests that have yet to be accepted are reissued from their saved positions.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            if (!assigned) {
                return List.of();
            }
            List<Position> path = new ArrayList<>(frames.size());
            for (Frame frame : frames) {
                path.add(frame.snapshot());
            }
            return List.of(new Split(config.scope, pages, path, finished));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // HTTP reads have no external acknowledgment; snapshotState carries progress.
    }

    /**
     * Resumes the single traversal using the saved route and read policy.
     *
     * <p>All serialized frames are checked before the reader starts transport.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException("ClickUp source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            pages = split.pages;
            finished = split.finished;
            for (Position position : split.path) {
                frames.add(new Frame(position));
            }
            assigned = true;
        }
    }

    static void validate(ClickUpConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.pages < 0
                || split.pages > config.maxPages
                || split.path == null
                || split.path.size() > MAX_DEPTH
                || split.finished != split.path.isEmpty()
                || split.finished && split.pages != 0) {
            throw invalidCheckpoint();
        }
        if (split.finished) {
            return;
        }
        ClickUpResource expected = config.resource.root();
        int used = 0;
        for (int index = 0; index < split.path.size(); index++) {
            Position current = split.path.get(index);
            if (current == null || current.resource != expected || !valid(current, config)) {
                throw invalidCheckpoint();
            }
            if (current.digest != null) {
                used++;
            }
            if (index + 1 < split.path.size()) {
                List<ClickUpResource> children = current.resource.children(config.resource);
                if (current.digest == null
                        || current.branch >= children.size()
                        || current.resource.isList() && !current.admitted) {
                    throw invalidCheckpoint();
                }
                expected = children.get(current.branch);
            }
        }
        if (used > split.pages) {
            throw invalidCheckpoint();
        }
    }

    private static boolean valid(Position value, ClickUpConfig config) {
        if (value.page < 0
                || value.page > config.maxPages
                || value.resource.pageLimit == 0 && value.page != 0
                || value.offset < 0
                || value.offset > offsetLimit(value.resource, config.maxBytes)
                || value.branch < 0
                || value.branch > value.resource.children(config.resource).size()
                || (value.digest == null
                        ? value.offset != 0 || value.branch != 0
                        : !digest(value.digest))
                || (value.page == 0 ? value.previous != null : !digest(value.previous))
                || value.admitted && (!value.resource.isList() || value.digest == null)
                || !validDigests(
                        value.seenLists,
                        value.resource == ClickUpResource.SPACE ? MAX_LISTS_PER_SPACE : 0)) {
            return false;
        }
        if (value.resource != ClickUpResource.LIST_COMMENTS || value.page == 0) {
            return value.cursor == null && validDigests(value.cursors, 0);
        }
        return value.cursor != null
                && value.cursor.date >= 0
                && ClickUpJson.validId(value.cursor.id)
                && validDigests(value.cursors, value.page)
                && value.cursors.size() == value.page
                && value.cursors.get(value.page - 1).equals(value.cursor.key());
    }

    private static int offsetLimit(ClickUpResource resource, int maxBytes) {
        if (resource == ClickUpResource.USER) {
            return 1;
        }
        return resource.pageLimit > 0 ? resource.pageLimit : maxBytes;
    }

    private static boolean validDigests(List<String> values, int limit) {
        return values != null
                && values.size() <= limit
                && values.stream().allMatch(ClickUpReader::digest)
                && new LinkedHashSet<>(values).size() == values.size();
    }

    private static boolean digest(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    private static IllegalArgumentException invalidCheckpoint() {
        return new IllegalArgumentException(
                "ClickUp source: checkpoint scope or traversal position is invalid");
    }

    /**
     * Records coordinator exhaustion for the polling thread.
     *
     * <p>An already assigned traversal owns its final completion independently.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Cancels outstanding requests and prevents later publications.
     *
     * <p>There is no need to wait on checkpoint locks to close the socket.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<Page> task = pending;
            if (task != null) {
                task.cancel(true);
            }
            worker.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
    }

    /**
     * Tracks one accepted response and its active row within the depth-first walk.
     *
     * <p>List and comment history are limited to the active Space and List respectively.
     */
    private static final class Frame {
        final ClickUpResource resource;
        final Set<String> cursors;
        final Set<String> seenLists;
        int page;
        int offset;
        int branch;
        String digest;
        String previous;
        CommentCursor cursor;
        boolean admitted;
        Page loaded;

        Frame(Position position) {
            resource = position.resource;
            page = position.page;
            offset = position.offset;
            branch = position.branch;
            digest = position.digest;
            previous = position.previous;
            cursor = position.cursor;
            cursors = new LinkedHashSet<>(position.cursors);
            seenLists = new LinkedHashSet<>(position.seenLists);
            admitted = position.admitted;
        }

        boolean exhausted() {
            return offset == loaded.ids.size();
        }

        String id() {
            return loaded.ids.get(offset);
        }

        void nextRow() {
            offset++;
            branch = 0;
            admitted = false;
            seenLists.clear();
        }

        void advance() {
            page++;
            offset = 0;
            branch = 0;
            digest = null;
            previous = loaded.content;
            cursor = loaded.comment;
            if (cursor != null) {
                cursors.add(cursor.key());
            }
            loaded = null;
        }

        Position snapshot() {
            return new Position(
                    resource,
                    page,
                    offset,
                    branch,
                    digest,
                    previous,
                    cursor,
                    new ArrayList<>(cursors),
                    new ArrayList<>(seenLists),
                    admitted);
        }
    }
}
