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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.GUILD_SHARDS;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.discord.DiscordSourceOptions.TOKEN;

/**
 * Validates the bot credential, read resource and native request budgets.
 *
 * <p>The credential contributes to the scope digest because guild inventory is tied to bot
 * identity.
 */
final class DiscordConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern TOKEN_PATTERN = Pattern.compile("[A-Za-z0-9._~-]{1,2048}");

    final String host = "discord.com";
    final String token;
    final Resource resource;
    final List<Integer> shards;
    final Integer pageSize;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    DiscordConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null || !TOKEN_PATTERN.matcher(token).matches()) {
            throw invalid("token must be the raw bot token without an authorization prefix");
        }
        resource = Resource.of(options.get(RESOURCE));
        List<Integer> configuredShards = options.get(GUILD_SHARDS);
        if (configuredShards == null
                || configuredShards.size() > 256
                || configuredShards.stream().anyMatch(s -> s == null || s < 0)
                || new HashSet<>(configuredShards).size() != configuredShards.size()) {
            throw invalid("guild_shards needs at most 256 distinct nonnegative selectors");
        }
        List<Integer> sorted = new ArrayList<>(configuredShards);
        sorted.sort(Integer::compareTo);
        shards = List.copyOf(sorted);
        pageSize =
                options.getOptional(PAGE_SIZE)
                        .map(value -> range(PAGE_SIZE, value, 1, 1000))
                        .orElse(null);
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(DiscordConfig::certificate)
                        .orElse(null);
        scope =
                DiscordJson.fingerprint(
                        List.of(
                                token,
                                resource.id,
                                shards.toString(),
                                String.valueOf(pageSize),
                                Integer.toString(maxPages)));
    }

    int shardCount() {
        return Math.max(1, shards.size());
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // Do not expose a worker filesystem path.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        return range(option, options.get(option), min, max);
    }

    private static int range(Option<Integer> option, Integer value, int min, int max) {
        if (value == null || value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Discord source: " + reason);
    }

    /**
     * Names the seven supported output resources.
     *
     * <p>Archive routes are read as parent inventory for messages.
     */
    enum Resource {
        GUILDS("guilds"),
        CHANNELS("channels"),
        MESSAGES("messages"),
        MEMBERS("members"),
        ROLES("roles"),
        THREADS("threads"),
        SCHEDULED_EVENTS("scheduled_events");

        final String id;

        Resource(String id) {
            this.id = id;
        }

        static Resource of(String value) {
            for (Resource resource : values()) {
                if (resource.id.equals(value)) {
                    return resource;
                }
            }
            throw invalid(
                    "resource must be guilds, channels, messages, members, roles, threads or scheduled_events");
        }
    }
}
