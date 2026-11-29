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
package org.apache.seatunnel.connectors.seatunnel.facebookpages;
/**
 * Defines eight output families and three hidden ID-only discovery edges.
 *
 * <p>Insight nodes are read independently so nested field-expansion pagination cannot truncate
 * them.
 */
enum FacebookPagesResource {
    POST_IDS("post_ids", "feed", true),
    VIDEO_IDS("video_ids", "videos", true),
    REEL_IDS("reel_ids", "video_reels", true),
    PAGE("page", "", false),
    POST("post", "feed", false),
    POST_INSIGHTS("post_insights", "insights", false),
    PAGE_INSIGHTS("page_insights", "insights", false),
    VIDEO_INSIGHTS("video_insights", "video_insights", false),
    REEL_INSIGHTS("reel_insights", "video_insights", false),
    COMMENT("comment", "comments", false),
    RATING("rating", "ratings", false);
    final String key, edge;
    final boolean hidden;

    FacebookPagesResource(String key, String edge, boolean hidden) {
        this.key = key;
        this.edge = edge;
        this.hidden = hidden;
    }

    FacebookPagesResource parent() {
        return this == POST_INSIGHTS || this == COMMENT
                ? POST_IDS
                : this == VIDEO_INSIGHTS ? VIDEO_IDS : this == REEL_INSIGHTS ? REEL_IDS : null;
    }

    FacebookPagesException failure(String reason) {
        return new FacebookPagesException(key + ": " + reason);
    }
}
