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

import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Identifies a page in the bounded guild, channel, thread and message traversal.
 *
 * <p>The checkpoint retains the raw position and, for archives, exact boundary identities.
 */
final class DiscordFrame implements Serializable {
    private static final long serialVersionUID = 1L;

    final Kind kind;
    final String guild;
    final String channel;
    final String cursor;
    final List<String> boundary;
    final int raw;
    final int phase;
    final String digest;

    DiscordFrame(
            Kind kind,
            String guild,
            String channel,
            String cursor,
            List<String> boundary,
            int raw,
            int phase,
            String digest) {
        this.kind = kind;
        this.guild = guild;
        this.channel = channel;
        this.cursor = cursor;
        this.boundary = List.copyOf(boundary);
        this.raw = raw;
        this.phase = phase;
        this.digest = digest;
    }

    static DiscordFrame guilds() {
        return enter(Kind.GUILDS, null, null);
    }

    static DiscordFrame enter(Kind kind, String guild, String channel) {
        return new DiscordFrame(kind, guild, channel, null, List.of(), 0, 0, null);
    }

    DiscordFrame at(int raw, int phase, String digest) {
        return new DiscordFrame(kind, guild, channel, cursor, boundary, raw, phase, digest);
    }

    DiscordFrame next(String cursor, List<String> boundary) {
        return new DiscordFrame(kind, guild, channel, cursor, boundary, 0, 0, null);
    }

    int limit(DiscordConfig config) {
        return kind.usesSnowflake() && config.pageSize != null
                ? Math.min(kind.max, config.pageSize)
                : kind.max;
    }

    String target(DiscordConfig config, int shard) {
        String base = "/api/v10";
        String path;
        switch (kind) {
            case GUILDS:
                path = base + "/users/@me/guilds";
                break;
            case CHANNELS:
            case MESSAGE_CHANNELS:
                return base + "/guilds/" + guild + "/channels";
            case MEMBERS:
                path = base + "/guilds/" + guild + "/members";
                break;
            case ROLES:
                return base + "/guilds/" + guild + "/roles";
            case ACTIVE:
                return base + "/guilds/" + guild + "/threads/active";
            case SCHEDULED:
                return base + "/guilds/" + guild + "/scheduled-events";
            case MESSAGES:
                path = base + "/channels/" + channel + "/messages";
                break;
            case PUBLIC_ARCHIVE:
                path = base + "/channels/" + channel + "/threads/archived/public";
                break;
            case PRIVATE_ARCHIVE:
                path = base + "/channels/" + channel + "/threads/archived/private";
                break;
            default:
                throw new IllegalStateException("unsupported Discord request");
        }
        String target = path + "?limit=" + limit(config);
        if (kind == Kind.GUILDS || kind == Kind.MEMBERS) {
            target += "&after=" + (cursor == null ? "0" : cursor);
        } else if (cursor != null) {
            // The advertised archive timestamp uses microsecond resolution. Require the API to
            // echo the saved timestamp group so a narrower server resolution fails visibly.
            String before =
                    kind.archive() ? Instant.parse(cursor).plusNanos(1000).toString() : cursor;
            target += "&before=" + URLEncoder.encode(before, StandardCharsets.UTF_8);
        }
        if (kind == Kind.GUILDS && !config.shards.isEmpty()) {
            target += "&shard=" + config.shards.get(shard);
        }
        return target;
    }

    /**
     * Selects the native page and visibility policy for one request kind.
     *
     * <p>Only conversation and thread discovery allow missing access or disappearing resources.
     */
    enum Kind {
        GUILDS(200),
        CHANNELS(10000),
        MESSAGE_CHANNELS(10000),
        MEMBERS(1000),
        ROLES(10000),
        ACTIVE(10000),
        SCHEDULED(10000),
        MESSAGES(100),
        PUBLIC_ARCHIVE(100),
        PRIVATE_ARCHIVE(100);

        final int max;

        Kind(int max) {
            this.max = max;
        }

        boolean archive() {
            return this == PUBLIC_ARCHIVE || this == PRIVATE_ARCHIVE;
        }

        boolean usesSnowflake() {
            return this == GUILDS || this == MEMBERS || this == MESSAGES;
        }

        boolean optional() {
            return this == MESSAGES || this == ACTIVE || archive();
        }

        boolean threadResponse() {
            return this == ACTIVE || archive();
        }
    }
}
