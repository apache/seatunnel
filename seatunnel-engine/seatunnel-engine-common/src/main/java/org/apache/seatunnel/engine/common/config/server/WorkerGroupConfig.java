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

package org.apache.seatunnel.engine.common.config.server;

import org.apache.seatunnel.api.options.EnvCommonOptions;

import lombok.Data;

import java.io.Serializable;
import java.util.regex.Pattern;

/**
 * The {@code worker-group} section of {@code seatunnel.yaml}.
 *
 * <p>The section only switches the feature on. The groups and their members are not configured in
 * the file: they are managed through the REST API and kept in the cluster state, so that every node
 * that can become the active master sees the same definition.
 */
@Data
public class WorkerGroupConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The built-in group used by jobs that do not name a group. It cannot be redefined. */
    public static final String DEFAULT_GROUP = EnvCommonOptions.WORKER_GROUP.defaultValue();

    public static final int NAME_MAX_LENGTH = 63;

    private static final Pattern NAME_PATTERN =
            Pattern.compile("[A-Za-z0-9._-]{1," + NAME_MAX_LENGTH + "}");

    private boolean enabled =
            ServerConfigOptions.MasterServerConfigOptions.WORKER_GROUP_ENABLED.defaultValue();

    /**
     * Tells whether a group name or a configured worker name is well-formed.
     *
     * @param name candidate name, may be null
     * @return true when the name has 1 to 63 characters out of letters, digits, '-', '_' and '.'
     */
    public static boolean isValidName(String name) {
        return name != null && NAME_PATTERN.matcher(name).matches();
    }
}
