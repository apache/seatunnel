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

package org.apache.seatunnel.engine.common.runtime.source;

import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.managed.ManagedSourceCapability;
import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;
import org.apache.seatunnel.engine.common.config.server.ThreadShareMode;

/** Selects the Source execution lane once, before task deployment. */
public final class ManagedSourceRuntimeSelector {

    private ManagedSourceRuntimeSelector() {}

    /**
     * Rejects a managed lane when task threads are shared with {@link ThreadShareMode#ALL}.
     *
     * <p>In that mode the cooperative worker pool may run consecutive turns of one task on
     * different Java threads, while the managed reader, coordinator, scheduler and assignment
     * tracker bind their event-loop owner to the first thread that runs them. Failing at plan time
     * gives a clear deployment error instead of an owner-thread violation on a later turn. Legacy
     * lanes are unaffected.
     *
     * @param selection lane selected for the Source
     * @param threadShareMode task execution thread share mode of the engine
     * @param sourceName Source action name used in the error message
     */
    public static void requireOwnedTaskThread(
            ManagedSourceRuntimeSelection selection,
            ThreadShareMode threadShareMode,
            String sourceName) {
        if (selection.getMode() != ManagedSourceRuntimeMode.LEGACY
                && threadShareMode == ThreadShareMode.ALL) {
            throw new IllegalStateException(
                    "Source "
                            + sourceName
                            + " selected the managed Source runtime lane "
                            + selection.getMode()
                            + ", which is not supported with task_execution_thread_share_mode=ALL;"
                            + " use OFF or PART, or disable managed-source-runtime");
        }
    }

    public static ManagedSourceRuntimeSelection select(
            SeaTunnelSource<?, ?, ?> source, ManagedSourceRuntimeConfig config) {
        return select(source, config, null);
    }

    /** A job can narrow the cluster permission, never turn on a disabled engine feature. */
    public static ManagedSourceRuntimeSelection select(
            SeaTunnelSource<?, ?, ?> source,
            ManagedSourceRuntimeConfig config,
            String configuredMode) {
        config.validate();
        String mode =
                configuredMode == null
                        ? (config.isEnabled() ? "MANAGED" : "LEGACY")
                        : configuredMode.trim().toUpperCase(java.util.Locale.ROOT);
        if (!"AUTO".equals(mode) && !"MANAGED".equals(mode) && !"LEGACY".equals(mode)) {
            throw new IllegalArgumentException(
                    "source.runtime.mode must be LEGACY, AUTO or MANAGED");
        }
        if (!config.isEnabled() && "MANAGED".equals(mode)) {
            throw new IllegalStateException(
                    "source.runtime.mode=MANAGED requires managed-source-runtime.enabled=true");
        }
        if (!config.isEnabled() || "LEGACY".equals(mode)) {
            return ManagedSourceRuntimeSelection.legacy();
        }
        String pluginName = source.getPluginName();
        if (pluginName == null || pluginName.trim().isEmpty()) {
            throw new IllegalStateException(
                    "Managed Source connector plugin name must not be blank");
        }

        ManagedSourceCapability capability = source.getManagedSourceCapability();
        if (capability == null
                || !capability.supportsManagedReader()
                || !capability.supportsManagedCoordinator()) {
            if ("AUTO".equals(mode)) {
                return ManagedSourceRuntimeSelection.legacy();
            }
            throw new IllegalStateException(
                    "Connector "
                            + pluginName
                            + " does not declare both managed Source Reader and coordinator capabilities while managed-source-runtime.enabled=true");
        }
        if (capability.getRuntimeProtocolVersion() != config.getRuntimeProtocolVersion()) {
            throw new IllegalStateException(
                    "Managed Source protocol mismatch for connector "
                            + pluginName
                            + ": engine="
                            + config.getRuntimeProtocolVersion()
                            + ", connector="
                            + capability.getRuntimeProtocolVersion());
        }
        if (capability.usesSourceEvents()) {
            throw new IllegalStateException(
                    "Connector "
                            + pluginName
                            + " uses SourceEvents, which are not supported by managed Source protocol version 1");
        }
        if (capability.supportsManagedCoordinator() && !capability.supportsAsyncEnumerator()) {
            throw new IllegalStateException(
                    "Connector "
                            + pluginName
                            + " declares a managed coordinator but does not opt into the event-loop-safe enumerator contract");
        }

        return new ManagedSourceRuntimeSelection(
                ManagedSourceRuntimeMode.MANAGED_READER_AND_COORDINATOR,
                capability.getRuntimeProtocolVersion(),
                capability.getConnectorStateVersion(),
                capability.getCapabilityDigest());
    }
}
