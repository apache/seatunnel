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

package org.apache.seatunnel.engine.server.metrics.archive;

/**
 * Provenance and completeness classification for terminal task-group, pipeline, and job metrics.
 *
 * <p>Distinguishes true zero values under {@link #COMPLETE} from missing data under {@link
 * #MISSING} and from plans that never dispatched under {@link #NOT_APPLICABLE}.
 */
public enum MetricsQuality {

    /** All applicable measurements and predecessor baselines were confirmed at terminal freeze. */
    COMPLETE,

    /**
     * Terminal sample was unavailable and the archived value falls back to the last confirmed
     * periodic backup.
     */
    BACKUP,

    /**
     * Usable values exist, but dimensions were truncated, a task close failed, predecessor lineage
     * had gaps, or terminal and backup sources were mixed.
     */
    PARTIAL,

    /**
     * Applicable measurements were expected, but no valid terminal sample or periodic backup was
     * available.
     */
    MISSING,

    /**
     * Plan or deployment authority proves no execution was ever dispatched, or the measurement is
     * not applicable to this group.
     */
    NOT_APPLICABLE
}
