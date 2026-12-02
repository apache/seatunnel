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

package org.apache.seatunnel.connectors.seatunnel.discord;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordFrame.Kind;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordJson.Item;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordJson.Page;
import org.apache.seatunnel.connectors.seatunnel.discord.DiscordSource.Split;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Traverses guild and thread inventory before reading the corresponding resource.
 *
 * <p>Exactly one page is fetched at a time, outside the checkpoint lock. The active branch retains
 * at most four pages, and ancestor pages contain routing fields only.
 */
final class DiscordReader implements SourceReader<SeaTunnelRow, Split> {
    private static final Logger LOG = LoggerFactory.getLogger(DiscordReader.class);
    private static final int ROWS_PER_POLL = 32;
    private static final int MAX_DEPTH = 4;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final DiscordConfig config;
    private final Context context;
    private final String table;
    private final DiscordHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final List<DiscordFrame> frames = new ArrayList<>(MAX_DEPTH);
    private final List<Page> pages = new ArrayList<>(MAX_DEPTH);
    private final EnumSet<Kind> reportedSkips = EnumSet.noneOf(Kind.class);
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-discord-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private boolean assigned;
    private boolean eof;
    private int shard;
    private int pageCount;

    DiscordReader(DiscordConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new DiscordHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Emits one bounded row chunk or advances one inventory branch.
     *
     * <p>A restored terminal split and an unassigned no-more reader finish without HTTP.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (frames.isEmpty()) {
                    if (assigned || noMore) {
                        eof = true;
                        context.signalNoMoreElement();
                    }
                    return;
                }
                try {
                    if (load()) {
                        if (inventory(frames.get(frames.size() - 1).kind)) {
                            descend();
                        } else {
                            publish(collector);
                        }
                    }
                } catch (Failure error) {
                    if (!closed.get()) {
                        throw new IOException(
                                "Discord resource "
                                        + config.resource.id
                                        + ": "
                                        + error.getMessage());
                    }
                }
            }
        }
    }

    private boolean load() throws Failure {
        int depth = pages.indexOf(null);
        if (depth < 0) {
            return true;
        }
        DiscordFrame frame = frames.get(depth);
        if (pending == null) {
            if (depth > 0) {
                DiscordFrame parent = frames.get(depth - 1);
                DiscordFrame expected = child(parent, pages.get(depth - 1).items.get(parent.raw));
                if (expected == null
                        || expected.kind != frame.kind
                        || !Objects.equals(expected.guild, frame.guild)
                        || !Objects.equals(expected.channel, frame.channel)) {
                    throw DiscordJson.failure(
                            "checkpointed parent no longer identifies the requested branch");
                }
            }
            if (frame.digest == null && pageCount >= config.maxPages) {
                throw DiscordJson.failure("max_pages exhausted before completing the resource");
            }
            String target = frame.target(config, shard);
            try {
                pending =
                        worker.submit(
                                () ->
                                        DiscordJson.page(
                                                http.fetch(target, frame.kind.optional()),
                                                frame,
                                                frame.limit(config),
                                                inventory(frame.kind)));
            } catch (RejectedExecutionException ignored) {
                throw DiscordJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        if (frame.digest != null
                && (!frame.digest.equals(fetched.digest) || frame.raw >= fetched.items.size())) {
            throw DiscordJson.failure("checkpointed page contents or continuation changed");
        }
        if (fetched.skipped && reportedSkips.add(frame.kind)) {
            LOG.warn(
                    "Discord {} read skipped a branch because access was denied or the resource disappeared.",
                    frame.kind);
        }
        pages.set(depth, fetched);
        if (frame.digest == null) {
            pageCount++;
            frames.set(depth, frame.at(0, 0, fetched.digest));
        }
        return pages.indexOf(null) < 0;
    }

    private boolean inventory(Kind kind) {
        switch (kind) {
            case GUILDS:
                return config.resource != Resource.GUILDS;
            case ACTIVE:
                return config.resource == Resource.MESSAGES;
            case MESSAGE_CHANNELS:
            case PUBLIC_ARCHIVE:
            case PRIVATE_ARCHIVE:
                return true;
            default:
                return false;
        }
    }

    private void descend() {
        int depth = frames.size() - 1;
        DiscordFrame current = frames.get(depth);
        Page page = pages.get(depth);
        if (current.raw == page.items.size()) {
            finishPage(depth, current, page);
            return;
        }
        DiscordFrame next = child(current, page.items.get(current.raw));
        if (next == null) {
            stepRow(depth, current);
        } else {
            frames.add(next);
            pages.add(null);
        }
    }

    private DiscordFrame child(DiscordFrame parent, Item item) {
        if (item == null) {
            return null;
        }
        switch (parent.kind) {
            case GUILDS:
                return DiscordFrame.enter(guildChild(parent.phase), item.id, null);
            case MESSAGE_CHANNELS:
                if ((item.type != 0 && item.type != 5)
                        || parent.phase >= 3
                        || (parent.phase == 2 && item.type == 5)) {
                    return null;
                }
                Kind childKind =
                        parent.phase == 0
                                ? Kind.MESSAGES
                                : (parent.phase == 1 ? Kind.PUBLIC_ARCHIVE : Kind.PRIVATE_ARCHIVE);
                return DiscordFrame.enter(childKind, parent.guild, item.id);
            case ACTIVE:
            case PUBLIC_ARCHIVE:
            case PRIVATE_ARCHIVE:
                return DiscordFrame.enter(Kind.MESSAGES, parent.guild, item.id);
            default:
                return null;
        }
    }

    private Kind guildChild(int phase) {
        switch (config.resource) {
            case CHANNELS:
                return Kind.CHANNELS;
            case MEMBERS:
                return Kind.MEMBERS;
            case ROLES:
                return Kind.ROLES;
            case SCHEDULED_EVENTS:
                return Kind.SCHEDULED;
            case THREADS:
                return Kind.ACTIVE;
            case MESSAGES:
                return phase == 0 ? Kind.MESSAGE_CHANNELS : Kind.ACTIVE;
            default:
                throw new IllegalStateException("guild output has no child route");
        }
    }

    /**
     * Publishes output and advances raw offsets atomically with snapshots.
     *
     * <p>The row's parent columns are derived from its verified native route.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int depth = frames.size() - 1;
        DiscordFrame current = frames.get(depth);
        Page page = pages.get(depth);
        int raw = current.raw;
        int limit = Math.min(raw + ROWS_PER_POLL, page.items.size());
        while (raw < limit && !closed.get()) {
            Item item = page.items.get(raw++);
            if (item != null) {
                String channel = current.kind == Kind.ACTIVE ? item.parent : current.channel;
                SeaTunnelRow row =
                        new SeaTunnelRow(new Object[] {item.id, current.guild, channel, item.data});
                row.setTableId(table);
                collector.collect(row);
            }
        }
        if (closed.get()) {
            return;
        }
        if (raw == page.items.size()) {
            finishPage(depth, current, page);
        } else {
            frames.set(depth, current.at(raw, current.phase, current.digest));
        }
    }

    private void stepRow(int depth, DiscordFrame current) {
        int next = current.raw + 1;
        Page page = pages.get(depth);
        if (next == page.items.size()) {
            finishPage(depth, current, page);
        } else {
            frames.set(depth, current.at(next, 0, current.digest));
        }
    }

    private void finishPage(int depth, DiscordFrame current, Page page) {
        if (page.next != null) {
            frames.set(depth, current.next(page.next, page.boundary));
            pages.set(depth, null);
            return;
        }
        frames.remove(depth);
        pages.remove(depth);
        if (depth == 0) {
            if (++shard < config.shardCount()) {
                frames.add(DiscordFrame.guilds());
                pages.add(null);
            }
            return;
        }
        DiscordFrame parent = frames.get(depth - 1);
        if (current.kind == Kind.MESSAGE_CHANNELS || parent.kind == Kind.MESSAGE_CHANNELS) {
            frames.set(depth - 1, parent.at(parent.raw, parent.phase + 1, parent.digest));
        } else {
            stepRow(depth - 1, parent);
        }
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw DiscordJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw DiscordJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw DiscordJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures only verified positions or terminal state.
     *
     * <p>A requested page receives its page credit only after acceptance.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            if (!assigned) {
                return List.of();
            }
            return List.of(
                    frames.isEmpty()
                            ? Split.finished(config.scope)
                            : new Split(config.scope, shard, pageCount, frames));
        }
    }

    /**
     * Establishes a new or restored source traversal before selecting a native route.
     *
     * <p>Structural validation precedes I/O. Loaded ancestors also verify the child identities.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw DiscordConfig.invalid("expected one resource split");
            }
            Split split = splits.get(0);
            validate(config, split);
            assigned = true;
            shard = split.shard;
            pageCount = split.pages;
            frames.addAll(split.frames);
            for (DiscordFrame ignored : frames) {
                pages.add(null);
            }
        }
    }

    static void validate(DiscordConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.frames == null
                || split.frames.size() > MAX_DEPTH
                || split.shard < 0
                || split.shard >= config.shardCount()
                || split.pages < 0
                || split.pages > config.maxPages
                || (split.frames.isEmpty() && (split.pages != 0 || split.shard != 0))) {
            throw invalidState();
        }
        for (int depth = 0; depth < split.frames.size(); depth++) {
            DiscordFrame frame = split.frames.get(depth);
            boolean ancestor = depth + 1 < split.frames.size();
            if (frame == null
                    || frame.kind == null
                    || !scope(frame, config, depth)
                    || frame.raw < 0
                    || frame.raw >= frame.limit(config)
                    || (frame.digest == null && (ancestor || frame.raw != 0 || frame.phase != 0))
                    || (frame.digest != null && !DIGEST.matcher(frame.digest).matches())
                    || (split.pages == 0 && (frame.digest != null || frame.cursor != null))
                    || !continuation(frame)) {
                throw invalidState();
            }
        }
    }

    private static boolean scope(DiscordFrame frame, DiscordConfig config, int depth) {
        if (depth == 0) {
            return frame.kind == Kind.GUILDS
                    && frame.guild == null
                    && frame.channel == null
                    && frame.phase >= 0
                    && frame.phase <= (config.resource == Resource.MESSAGES ? 1 : 0);
        }
        if (frame.kind == Kind.GUILDS || !DiscordJson.isId(frame.guild)) {
            return false;
        }
        if (frame.kind == Kind.MESSAGES || frame.kind.archive()) {
            return depth >= 2
                    && config.resource == Resource.MESSAGES
                    && frame.phase == 0
                    && DiscordJson.isId(frame.channel);
        }
        return depth == 1
                && frame.channel == null
                && frame.phase >= 0
                && frame.phase <= (frame.kind == Kind.MESSAGE_CHANNELS ? 3 : 0);
    }

    private static boolean continuation(DiscordFrame frame) {
        if (frame.boundary == null) {
            return false;
        }
        if (frame.cursor == null) {
            return frame.boundary.isEmpty();
        }
        if (frame.kind.usesSnowflake()) {
            return DiscordJson.isId(frame.cursor) && frame.boundary.isEmpty();
        }
        if (!frame.kind.archive()
                || frame.boundary.isEmpty()
                || frame.boundary.size() > frame.kind.max
                || new HashSet<>(frame.boundary).size() != frame.boundary.size()
                || !frame.boundary.stream().allMatch(DiscordJson::isId)) {
            return false;
        }
        try {
            return DiscordJson.timestamp(frame.cursor).toString().equals(frame.cursor);
        } catch (Failure ignored) {
            return false;
        }
    }

    private static IllegalArgumentException invalidState() {
        return DiscordConfig.invalid("invalid checkpoint or incompatible resource scope");
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Discord has no external bookmark to commit.
     *
     * <p>SeaTunnel persists and restores the validated split coordinates.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Interrupts active network work and makes early cancellation persistent.
     *
     * <p>The engine does not need to hold any source progress lock when calling this hook.
     */
    @Override
    public void cancel() {
        close();
    }

    /**
     * Shuts down both the page worker and the underlying socket.
     *
     * <p>Both cancellation and normal source shutdown use this idempotent path.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<Page> fetch = pending;
            if (fetch != null) {
                fetch.cancel(true);
            }
            worker.shutdownNow();
        }
    }
}
